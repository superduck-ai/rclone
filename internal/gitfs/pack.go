package gitfs

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Pkt-line constants for Git Protocol v2.
const (
	pktFlush = "0000"
	pktDelim = "0001"
)

// EncodePktLine encodes a payload string as a Git pkt-line.
func EncodePktLine(payload string) string {
	return fmt.Sprintf("%04x%s", len(payload)+4, payload)
}

// FetchOptions controls optional Git Protocol v2 fetch parameters.
type FetchOptions struct {
	Deepen int    // e.g. 1 for shallow commit+tree fetch
	Filter string // e.g. "blob:none" or "blob:limit=5m"
}

// BuildFetchRequest builds a Git Protocol v2 `command=fetch` HTTP request body
// requesting the specified OIDs (commits, trees, or blobs).
func BuildFetchRequest(oids []string, opts FetchOptions) []byte {
	var buf bytes.Buffer
	buf.WriteString(EncodePktLine("command=fetch\n"))
	buf.WriteString(EncodePktLine("agent=rclone-gitfs/0.1\n"))
	buf.WriteString(pktDelim)
	buf.WriteString(EncodePktLine("ofs-delta\n"))
	if opts.Deepen > 0 {
		buf.WriteString(EncodePktLine(fmt.Sprintf("deepen %d\n", opts.Deepen)))
	}
	if opts.Filter != "" {
		buf.WriteString(EncodePktLine(fmt.Sprintf("filter %s\n", opts.Filter)))
	}
	for _, oid := range oids {
		buf.WriteString(EncodePktLine(fmt.Sprintf("want %s\n", strings.ToLower(oid))))
	}
	buf.WriteString(EncodePktLine("done\n"))
	buf.WriteString(pktFlush)
	return buf.Bytes()
}

// sidebandPackReader demultiplexes a Git Protocol v2 `fetch` HTTP response and
// streams only the raw PACK bytes from sideband channel 1.
type sidebandPackReader struct {
	br       *bufio.Reader
	inPack   bool
	chunk    []byte
	eof      bool
	sideErr  error
}

func newSidebandPackReader(r io.Reader) *sidebandPackReader {
	return &sidebandPackReader{br: bufio.NewReaderSize(r, 64*1024)}
}

func readPktLine(br *bufio.Reader) (data []byte, special string, err error) {
	var hdr [4]byte
	if _, err = io.ReadFull(br, hdr[:]); err != nil {
		return nil, "", err
	}
	s := string(hdr[:])
	switch s {
	case pktFlush, pktDelim, "0002":
		return nil, s, nil
	}
	n, err := strconv.ParseInt(s, 16, 32)
	if err != nil || n < 4 {
		return nil, "", fmt.Errorf("invalid pkt-line header %q", s)
	}
	if n == 4 {
		return nil, "", nil
	}
	buf := make([]byte, n-4)
	if _, err = io.ReadFull(br, buf); err != nil {
		return nil, "", err
	}
	return buf, "", nil
}

func (s *sidebandPackReader) Read(p []byte) (int, error) {
	if s.sideErr != nil {
		return 0, s.sideErr
	}
	for len(s.chunk) == 0 {
		if s.eof {
			return 0, io.EOF
		}
		line, special, err := readPktLine(s.br)
		if err != nil {
			if errors.Is(err, io.EOF) {
				s.eof = true
				return 0, io.EOF
			}
			return 0, err
		}
		if special == pktFlush {
			if s.inPack {
				s.eof = true
				return 0, io.EOF
			}
			continue
		}
		if special != "" || len(line) == 0 {
			continue
		}
		if !s.inPack {
			if strings.TrimSpace(string(line)) == "packfile" {
				s.inPack = true
			}
			continue
		}
		channel := line[0]
		payload := line[1:]
		switch channel {
		case 1:
			s.chunk = payload
		case 2:
			// Progress message; ignore.
		case 3:
			s.sideErr = fmt.Errorf("remote git error: %s", strings.TrimSpace(string(payload)))
			return 0, s.sideErr
		}
	}
	n := copy(p, s.chunk)
	s.chunk = s.chunk[n:]
	return n, nil
}

// ComputeGitOID returns the 40-char lowercase hex SHA-1 of a Git object.
func ComputeGitOID(objType ObjectType, payload []byte) string {
	h := sha1.New()
	_, _ = fmt.Fprintf(h, "%s %d\x00", objType.String(), len(payload))
	_, _ = h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

// BaseLookupFn looks up a base object by OID when resolving REF_DELTA entries
// whose base is already stored outside the current pack stream.
type BaseLookupFn func(oid string) (ObjectType, []byte, bool)

// ObjectCallback is invoked immediately as each Git object is unpacked from the stream.
type ObjectCallback func(objType ObjectType, oid string, payload []byte) error

type unpackedObj struct {
	objType ObjectType
	oid     string
	data    []byte
}

type pendingRefDelta struct {
	baseOID string
	delta   []byte
	offset  int64
}

// countingByteReader wraps a *bufio.Reader and tracks exact bytes consumed so
// zlib.NewReader (which consumes via io.ByteReader) leaves the stream aligned
// at the exact next packfile entry boundary.
type countingByteReader struct {
	br     *bufio.Reader
	offset int64
}

func (c *countingByteReader) Read(p []byte) (int, error) {
	n, err := c.br.Read(p)
	c.offset += int64(n)
	return n, err
}

func (c *countingByteReader) ReadByte() (byte, error) {
	b, err := c.br.ReadByte()
	if err == nil {
		c.offset++
	}
	return b, err
}

// UnpackStream streams a Git v2 packfile from r, invoking onObject as soon as each
// object (including OFS_DELTA and REF_DELTA objects) is reconstructed.
func UnpackStream(r io.Reader, lookupBase BaseLookupFn, onObject ObjectCallback) error {
	cr := &countingByteReader{br: bufio.NewReaderSize(r, 64*1024)}

	var hdr [12]byte
	if _, err := io.ReadFull(cr, hdr[:]); err != nil {
		return fmt.Errorf("read pack header: %w", err)
	}
	if string(hdr[:4]) != "PACK" {
		return fmt.Errorf("invalid pack signature %q", string(hdr[:4]))
	}
	version := binary.BigEndian.Uint32(hdr[4:8])
	if version != 2 && version != 3 {
		return fmt.Errorf("unsupported pack version %d", version)
	}
	objCount := binary.BigEndian.Uint32(hdr[8:12])

	byOffset := make(map[int64]unpackedObj, objCount)
	byOID := make(map[string]unpackedObj, objCount)
	var pending []pendingRefDelta

	emit := func(entryOffset int64, objType ObjectType, data []byte) error {
		oid := ComputeGitOID(objType, data)
		obj := unpackedObj{objType: objType, oid: oid, data: data}
		byOffset[entryOffset] = obj
		byOID[oid] = obj
		return onObject(objType, oid, data)
	}

	for i := uint32(0); i < objCount; i++ {
		entryOffset := cr.offset
		b, err := cr.ReadByte()
		if err != nil {
			return fmt.Errorf("read entry %d header: %w", i, err)
		}
		objType := ObjectType((b >> 4) & 0x7)
		size := uint64(b & 0x0f)
		shift := uint(4)
		for b&0x80 != 0 {
			b, err = cr.ReadByte()
			if err != nil {
				return fmt.Errorf("read entry %d size varint: %w", i, err)
			}
			size |= uint64(b&0x7f) << shift
			shift += 7
		}
		_ = size

		var ofsDeltaNeg int64
		var refBaseOID string
		switch objType {
		case TypeOfsDelta:
			b, err = cr.ReadByte()
			if err != nil {
				return fmt.Errorf("read entry %d ofs_delta: %w", i, err)
			}
			neg := int64(b & 0x7f)
			for b&0x80 != 0 {
				b, err = cr.ReadByte()
				if err != nil {
					return fmt.Errorf("read entry %d ofs_delta cont: %w", i, err)
				}
				neg = ((neg + 1) << 7) | int64(b&0x7f)
			}
			ofsDeltaNeg = neg
		case TypeRefDelta:
			var rawOID [20]byte
			if _, err = io.ReadFull(cr, rawOID[:]); err != nil {
				return fmt.Errorf("read entry %d ref_delta base oid: %w", i, err)
			}
			refBaseOID = hex.EncodeToString(rawOID[:])
		}

		zr, err := zlib.NewReader(cr)
		if err != nil {
			return fmt.Errorf("entry %d zlib init: %w", i, err)
		}
		payload, err := io.ReadAll(zr)
		closeErr := zr.Close()
		if err != nil {
			return fmt.Errorf("entry %d zlib inflate: %w", i, err)
		}
		if closeErr != nil {
			return fmt.Errorf("entry %d zlib close: %w", i, closeErr)
		}

		switch objType {
		case TypeCommit, TypeTree, TypeBlob, TypeTag:
			if err := emit(entryOffset, objType, payload); err != nil {
				return err
			}
		case TypeOfsDelta:
			baseOffset := entryOffset - ofsDeltaNeg
			base, ok := byOffset[baseOffset]
			if !ok {
				return fmt.Errorf("entry %d ofs_delta missing base at offset %d", i, baseOffset)
			}
			reconstructed, err := ApplyGitDelta(base.data, payload)
			if err != nil {
				return fmt.Errorf("entry %d apply ofs_delta: %w", i, err)
			}
			if err := emit(entryOffset, base.objType, reconstructed); err != nil {
				return err
			}
		case TypeRefDelta:
			base, ok := byOID[refBaseOID]
			if !ok && lookupBase != nil {
				if bt, bd, found := lookupBase(refBaseOID); found {
					base = unpackedObj{objType: bt, oid: refBaseOID, data: bd}
					ok = true
				}
			}
			if !ok {
				pending = append(pending, pendingRefDelta{
					baseOID: refBaseOID,
					delta:   payload,
					offset:  entryOffset,
				})
				continue
			}
			reconstructed, err := ApplyGitDelta(base.data, payload)
			if err != nil {
				return fmt.Errorf("entry %d apply ref_delta: %w", i, err)
			}
			if err := emit(entryOffset, base.objType, reconstructed); err != nil {
				return err
			}
		default:
			return fmt.Errorf("entry %d unsupported object type %d", i, objType)
		}
	}

	// Resolve any out-of-order REF_DELTA entries whose base appeared later in the pack.
	for len(pending) > 0 {
		progressed := false
		var remaining []pendingRefDelta
		for _, pd := range pending {
			base, ok := byOID[pd.baseOID]
			if !ok && lookupBase != nil {
				if bt, bd, found := lookupBase(pd.baseOID); found {
					base = unpackedObj{objType: bt, oid: pd.baseOID, data: bd}
					ok = true
				}
			}
			if !ok {
				remaining = append(remaining, pd)
				continue
			}
			reconstructed, err := ApplyGitDelta(base.data, pd.delta)
			if err != nil {
				return fmt.Errorf("apply deferred ref_delta %s: %w", pd.baseOID, err)
			}
			if err := emit(pd.offset, base.objType, reconstructed); err != nil {
				return err
			}
			progressed = true
		}
		if !progressed {
			return fmt.Errorf("unresolved %d ref_delta entries (missing base %s)", len(remaining), remaining[0].baseOID)
		}
		pending = remaining
	}

	// Drain trailing 20-byte pack checksum.
	var checksum [20]byte
	_, _ = io.ReadFull(cr, checksum[:])
	return nil
}

// ApplyGitDelta applies a Git binary delta stream onto base and returns the reconstructed bytes.
func ApplyGitDelta(base, delta []byte) ([]byte, error) {
	pos := 0
	readVarint := func() (uint64, error) {
		var val uint64
		var shift uint
		for {
			if pos >= len(delta) {
				return 0, errors.New("delta truncated in varint")
			}
			b := delta[pos]
			pos++
			val |= uint64(b&0x7f) << shift
			if b&0x80 == 0 {
				return val, nil
			}
			shift += 7
		}
	}

	srcSize, err := readVarint()
	if err != nil {
		return nil, err
	}
	if int(srcSize) != len(base) {
		return nil, fmt.Errorf("delta base size mismatch: got %d, want %d", len(base), srcSize)
	}
	dstSize, err := readVarint()
	if err != nil {
		return nil, err
	}

	out := make([]byte, 0, dstSize)
	for pos < len(delta) {
		cmd := delta[pos]
		pos++
		if cmd&0x80 != 0 {
			var cpOff, cpSize uint32
			if cmd&0x01 != 0 {
				if pos >= len(delta) {
					return nil, errors.New("delta truncated in copy offset")
				}
				cpOff |= uint32(delta[pos])
				pos++
			}
			if cmd&0x02 != 0 {
				if pos >= len(delta) {
					return nil, errors.New("delta truncated in copy offset")
				}
				cpOff |= uint32(delta[pos]) << 8
				pos++
			}
			if cmd&0x04 != 0 {
				if pos >= len(delta) {
					return nil, errors.New("delta truncated in copy offset")
				}
				cpOff |= uint32(delta[pos]) << 16
				pos++
			}
			if cmd&0x08 != 0 {
				if pos >= len(delta) {
					return nil, errors.New("delta truncated in copy offset")
				}
				cpOff |= uint32(delta[pos]) << 24
				pos++
			}
			if cmd&0x10 != 0 {
				if pos >= len(delta) {
					return nil, errors.New("delta truncated in copy size")
				}
				cpSize |= uint32(delta[pos])
				pos++
			}
			if cmd&0x20 != 0 {
				if pos >= len(delta) {
					return nil, errors.New("delta truncated in copy size")
				}
				cpSize |= uint32(delta[pos]) << 8
				pos++
			}
			if cmd&0x40 != 0 {
				if pos >= len(delta) {
					return nil, errors.New("delta truncated in copy size")
				}
				cpSize |= uint32(delta[pos]) << 16
				pos++
			}
			if cpSize == 0 {
				cpSize = 0x10000
			}
			end := int(cpOff) + int(cpSize)
			if end > len(base) {
				return nil, fmt.Errorf("delta copy out of range [%d:%d] > %d", cpOff, end, len(base))
			}
			out = append(out, base[cpOff:end]...)
		} else if cmd != 0 {
			n := int(cmd)
			if pos+n > len(delta) {
				return nil, errors.New("delta truncated in literal insert")
			}
			out = append(out, delta[pos:pos+n]...)
			pos += n
		} else {
			return nil, errors.New("delta contains reserved opcode 0x00")
		}
	}

	if uint64(len(out)) != dstSize {
		return nil, fmt.Errorf("delta output size mismatch: got %d, want %d", len(out), dstSize)
	}
	return out, nil
}

// FetchRawPack executes a Git Protocol v2 `git-upload-pack` HTTP POST request and
// returns the raw PACK bytes stripped of sideband framing.
func (c *GitHubClient) FetchRawPack(
	ctx context.Context,
	repo string,
	oids []string,
	opts FetchOptions,
) ([]byte, error) {
	if len(oids) == 0 {
		return nil, nil
	}
	cleanRepo := strings.TrimSuffix(strings.Trim(repo, "/"), ".git")
	endpoint := fmt.Sprintf("%s/%s.git/git-upload-pack", c.GitBaseURL, cleanRepo)
	body := BuildFetchRequest(oids, opts)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	req.Header.Set("Accept", "application/x-git-upload-pack-result")
	req.Header.Set("Git-Protocol", "version=2")
	req.Header.Set("User-Agent", "rclone-gitfs/0.1")
	if c.Token != "" {
		req.SetBasicAuth("x-access-token", c.Token)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("git-upload-pack %s: %w", endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("git-upload-pack %s returned %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	return io.ReadAll(newSidebandPackReader(resp.Body))
}

// ParseCommitMeta extracts the root tree SHA and committer timestamp from a raw Git commit object.
func ParseCommitMeta(payload []byte) (treeSHA string, commitTime time.Time, err error) {
	text := string(payload)
	if idx := strings.Index(text, "\n\n"); idx >= 0 {
		text = text[:idx]
	}
	var authorTime time.Time
	for _, line := range strings.Split(text, "\n") {
		switch {
		case strings.HasPrefix(line, "tree "):
			cand := strings.TrimSpace(strings.TrimPrefix(line, "tree "))
			if isHexSHA1(cand) {
				treeSHA = strings.ToLower(cand)
			}
		case strings.HasPrefix(line, "committer "):
			if ts, ok := parseGitIdentTime(line); ok {
				commitTime = ts
			}
		case strings.HasPrefix(line, "author "):
			if ts, ok := parseGitIdentTime(line); ok {
				authorTime = ts
			}
		}
	}
	if commitTime.IsZero() {
		commitTime = authorTime
	}
	if treeSHA == "" {
		return "", time.Time{}, errors.New("commit object missing tree header")
	}
	return treeSHA, commitTime, nil
}

func parseGitIdentTime(line string) (time.Time, bool) {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return time.Time{}, false
	}
	sec, err := strconv.ParseInt(fields[len(fields)-2], 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(sec, 0).UTC(), true
}

type packIdxEntry struct {
	oidRaw [20]byte
	crc    uint32
	offset uint64
}

// IndexPackfile parses a complete Git v2 packfile in memory, builds a standard Git Pack
// Index v2 (.idx) file, and returns the pack SHA-1 and CommitInfo (if a commit object was found).
// This avoids unpacking thousands of tree objects into individual loose files on disk.
func IndexPackfile(packBytes []byte, lookupBase BaseLookupFn) (idxBytes []byte, packSHA string, commit *CommitInfo, err error) {
	if len(packBytes) < 32 {
		return nil, "", nil, errors.New("packfile too short")
	}
	if string(packBytes[:4]) != "PACK" {
		return nil, "", nil, fmt.Errorf("invalid pack signature %q", string(packBytes[:4]))
	}
	version := binary.BigEndian.Uint32(packBytes[4:8])
	if version != 2 && version != 3 {
		return nil, "", nil, fmt.Errorf("unsupported pack version %d", version)
	}
	objCount := binary.BigEndian.Uint32(packBytes[8:12])
	packTrailer := packBytes[len(packBytes)-20:]
	packSHA = hex.EncodeToString(packTrailer)

	cr := &countingByteReader{br: bufio.NewReaderSize(bytes.NewReader(packBytes[12:len(packBytes)-20]), 64*1024)}
	cr.offset = 12

	byOffset := make(map[int64]unpackedObj, objCount)
	byOID := make(map[string]unpackedObj, objCount)
	entries := make([]packIdxEntry, 0, objCount)

	type pendingEntry struct {
		baseOID string
		delta   []byte
		start   int64
		end     int64
	}
	var pending []pendingEntry

	record := func(start, end int64, objType ObjectType, data []byte) error {
		oid := ComputeGitOID(objType, data)
		obj := unpackedObj{objType: objType, oid: oid, data: data}
		byOffset[start] = obj
		byOID[oid] = obj

		rawOID, err := hex.DecodeString(oid)
		if err != nil || len(rawOID) != 20 {
			return fmt.Errorf("invalid oid %q", oid)
		}
		var oidArr [20]byte
		copy(oidArr[:], rawOID)
		entries = append(entries, packIdxEntry{
			oidRaw: oidArr,
			crc:    crc32.ChecksumIEEE(packBytes[start:end]),
			offset: uint64(start),
		})
		if objType == TypeCommit && commit == nil {
			if treeSHA, ts, parseErr := ParseCommitMeta(data); parseErr == nil {
				commit = &CommitInfo{
					CommitSHA:  oid,
					TreeSHA:    treeSHA,
					CommitTime: ts,
				}
			}
		}
		return nil
	}

	for i := uint32(0); i < objCount; i++ {
		entryStart := cr.offset
		b, err := cr.ReadByte()
		if err != nil {
			return nil, "", nil, fmt.Errorf("index pack entry %d header: %w", i, err)
		}
		objType := ObjectType((b >> 4) & 0x7)
		for b&0x80 != 0 {
			b, err = cr.ReadByte()
			if err != nil {
				return nil, "", nil, fmt.Errorf("index pack entry %d size: %w", i, err)
			}
		}

		var ofsDeltaNeg int64
		var refBaseOID string
		switch objType {
		case TypeOfsDelta:
			b, err = cr.ReadByte()
			if err != nil {
				return nil, "", nil, fmt.Errorf("index pack entry %d ofs_delta: %w", i, err)
			}
			neg := int64(b & 0x7f)
			for b&0x80 != 0 {
				b, err = cr.ReadByte()
				if err != nil {
					return nil, "", nil, fmt.Errorf("index pack entry %d ofs_delta cont: %w", i, err)
				}
				neg = ((neg + 1) << 7) | int64(b&0x7f)
			}
			ofsDeltaNeg = neg
		case TypeRefDelta:
			var rawOID [20]byte
			if _, err = io.ReadFull(cr, rawOID[:]); err != nil {
				return nil, "", nil, fmt.Errorf("index pack entry %d ref_delta: %w", i, err)
			}
			refBaseOID = hex.EncodeToString(rawOID[:])
		}

		zr, err := zlib.NewReader(cr)
		if err != nil {
			return nil, "", nil, fmt.Errorf("index pack entry %d zlib init: %w", i, err)
		}
		payload, err := io.ReadAll(zr)
		closeErr := zr.Close()
		if err != nil {
			return nil, "", nil, fmt.Errorf("index pack entry %d zlib inflate: %w", i, err)
		}
		if closeErr != nil {
			return nil, "", nil, fmt.Errorf("index pack entry %d zlib close: %w", i, closeErr)
		}
		entryEnd := cr.offset

		switch objType {
		case TypeCommit, TypeTree, TypeBlob, TypeTag:
			if err := record(entryStart, entryEnd, objType, payload); err != nil {
				return nil, "", nil, err
			}
		case TypeOfsDelta:
			base, ok := byOffset[entryStart-ofsDeltaNeg]
			if !ok {
				return nil, "", nil, fmt.Errorf("index pack entry %d missing ofs_delta base", i)
			}
			reconstructed, err := ApplyGitDelta(base.data, payload)
			if err != nil {
				return nil, "", nil, fmt.Errorf("index pack entry %d apply ofs_delta: %w", i, err)
			}
			if err := record(entryStart, entryEnd, base.objType, reconstructed); err != nil {
				return nil, "", nil, err
			}
		case TypeRefDelta:
			base, ok := byOID[refBaseOID]
			if !ok && lookupBase != nil {
				if bt, bd, found := lookupBase(refBaseOID); found {
					base = unpackedObj{objType: bt, oid: refBaseOID, data: bd}
					ok = true
				}
			}
			if !ok {
				pending = append(pending, pendingEntry{
					baseOID: refBaseOID,
					delta:   payload,
					start:   entryStart,
					end:     entryEnd,
				})
				continue
			}
			reconstructed, err := ApplyGitDelta(base.data, payload)
			if err != nil {
				return nil, "", nil, fmt.Errorf("index pack entry %d apply ref_delta: %w", i, err)
			}
			if err := record(entryStart, entryEnd, base.objType, reconstructed); err != nil {
				return nil, "", nil, err
			}
		default:
			return nil, "", nil, fmt.Errorf("index pack entry %d unsupported type %d", i, objType)
		}
	}

	for len(pending) > 0 {
		progressed := false
		var remaining []pendingEntry
		for _, pd := range pending {
			base, ok := byOID[pd.baseOID]
			if !ok && lookupBase != nil {
				if bt, bd, found := lookupBase(pd.baseOID); found {
					base = unpackedObj{objType: bt, oid: pd.baseOID, data: bd}
					ok = true
				}
			}
			if !ok {
				remaining = append(remaining, pd)
				continue
			}
			reconstructed, err := ApplyGitDelta(base.data, pd.delta)
			if err != nil {
				return nil, "", nil, fmt.Errorf("index pack deferred ref_delta: %w", err)
			}
			if err := record(pd.start, pd.end, base.objType, reconstructed); err != nil {
				return nil, "", nil, err
			}
			progressed = true
		}
		if !progressed {
			return nil, "", nil, fmt.Errorf("index pack unresolved %d ref_delta entries", len(remaining))
		}
		pending = remaining
	}

	// Sort entries lexicographically by 20-byte OID as required by Git Pack Index v2.
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].oidRaw[:], entries[j].oidRaw[:]) < 0
	})

	var idx bytes.Buffer
	idx.Grow(8 + 256*4 + len(entries)*28 + 40)
	// Magic + version 2.
	idx.Write([]byte{0xff, 't', 'O', 'c'})
	_ = binary.Write(&idx, binary.BigEndian, uint32(2))

	// 256-entry fanout table.
	var fanout [256]uint32
	for _, e := range entries {
		fanout[e.oidRaw[0]]++
	}
	var running uint32
	for i := 0; i < 256; i++ {
		running += fanout[i]
		_ = binary.Write(&idx, binary.BigEndian, running)
	}

	// Sorted 20-byte OID table.
	for _, e := range entries {
		idx.Write(e.oidRaw[:])
	}
	// 4-byte CRC32 table.
	for _, e := range entries {
		_ = binary.Write(&idx, binary.BigEndian, e.crc)
	}
	// 4-byte offset table (with 64-bit overflow table if ever >= 2GiB).
	var largeOffsets []uint64
	for _, e := range entries {
		if e.offset < 0x80000000 {
			_ = binary.Write(&idx, binary.BigEndian, uint32(e.offset))
		} else {
			_ = binary.Write(&idx, binary.BigEndian, uint32(0x80000000|uint32(len(largeOffsets))))
			largeOffsets = append(largeOffsets, e.offset)
		}
	}
	for _, off := range largeOffsets {
		_ = binary.Write(&idx, binary.BigEndian, off)
	}

	// Pack SHA-1 trailer + index SHA-1 checksum.
	idx.Write(packTrailer)
	idxSum := sha1.Sum(idx.Bytes())
	idx.Write(idxSum[:])
	return idx.Bytes(), packSHA, commit, nil
}

// FetchPack executes a Git Protocol v2 `git-upload-pack` HTTP POST request for the
// given OIDs and streams unpacked objects directly to onObject.
func (c *GitHubClient) FetchPack(
	ctx context.Context,
	repo string,
	oids []string,
	opts FetchOptions,
	lookupBase BaseLookupFn,
	onObject ObjectCallback,
) error {
	if len(oids) == 0 {
		return nil
	}
	cleanRepo := strings.TrimSuffix(strings.Trim(repo, "/"), ".git")
	endpoint := fmt.Sprintf("%s/%s.git/git-upload-pack", c.GitBaseURL, cleanRepo)
	body := BuildFetchRequest(oids, opts)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	req.Header.Set("Accept", "application/x-git-upload-pack-result")
	req.Header.Set("Git-Protocol", "version=2")
	req.Header.Set("User-Agent", "rclone-gitfs/0.1")
	if c.Token != "" {
		req.SetBasicAuth("x-access-token", c.Token)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("git-upload-pack %s: %w", endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("git-upload-pack %s returned %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	packReader := newSidebandPackReader(resp.Body)
	return UnpackStream(packReader, lookupBase, onObject)
}

// ResolveRefViaLsRefs resolves a branch, tag, or HEAD to a 40-char commit SHA using
// Git Protocol v2 `command=ls-refs` without consuming GitHub REST API rate limits.
func (c *GitHubClient) ResolveRefViaLsRefs(ctx context.Context, repo, ref string) (string, error) {
	if isHexSHA1(ref) {
		return strings.ToLower(ref), nil
	}
	if ref == "" {
		ref = "HEAD"
	}

	var reqBuf bytes.Buffer
	reqBuf.WriteString(EncodePktLine("command=ls-refs\n"))
	reqBuf.WriteString(EncodePktLine("agent=rclone-gitfs/0.1\n"))
	reqBuf.WriteString(pktDelim)
	reqBuf.WriteString(EncodePktLine("peel\n"))
	if ref == "HEAD" {
		reqBuf.WriteString(EncodePktLine("ref-prefix HEAD\n"))
	} else if strings.HasPrefix(ref, "refs/") {
		reqBuf.WriteString(EncodePktLine(fmt.Sprintf("ref-prefix %s\n", ref)))
	} else {
		reqBuf.WriteString(EncodePktLine(fmt.Sprintf("ref-prefix refs/heads/%s\n", ref)))
		reqBuf.WriteString(EncodePktLine(fmt.Sprintf("ref-prefix refs/tags/%s\n", ref)))
	}
	reqBuf.WriteString(pktFlush)

	cleanRepo := strings.TrimSuffix(strings.Trim(repo, "/"), ".git")
	endpoint := fmt.Sprintf("%s/%s.git/git-upload-pack", c.GitBaseURL, cleanRepo)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBuf.Bytes()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	req.Header.Set("Accept", "application/x-git-upload-pack-result")
	req.Header.Set("Git-Protocol", "version=2")
	req.Header.Set("User-Agent", "rclone-gitfs/0.1")
	if c.Token != "" {
		req.SetBasicAuth("x-access-token", c.Token)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("ls-refs %s returned %d", endpoint, resp.StatusCode)
	}

	br := bufio.NewReader(resp.Body)
	var headSHA, branchSHA, tagSHA, peeledTagSHA string
	wantHead := ref == "HEAD"
	wantBranch := "refs/heads/" + ref
	wantTag := "refs/tags/" + ref

	for {
		line, special, err := readPktLine(br)
		if err != nil || special == pktFlush {
			break
		}
		if special != "" || len(line) == 0 {
			continue
		}
		fields := strings.Fields(strings.TrimSpace(string(line)))
		if len(fields) < 2 || !isHexSHA1(fields[0]) {
			continue
		}
		oid := strings.ToLower(fields[0])
		name := fields[1]
		var peeled string
		for _, attr := range fields[2:] {
			if strings.HasPrefix(attr, "peeled:") {
				cand := strings.TrimPrefix(attr, "peeled:")
				if isHexSHA1(cand) {
					peeled = strings.ToLower(cand)
				}
			}
		}
		switch {
		case wantHead && name == "HEAD":
			headSHA = oid
		case name == ref:
			branchSHA = oid
		case name == wantBranch:
			branchSHA = oid
		case name == wantTag:
			tagSHA = oid
			if peeled != "" {
				peeledTagSHA = peeled
			}
		}
	}

	switch {
	case headSHA != "":
		return headSHA, nil
	case branchSHA != "":
		return branchSHA, nil
	case peeledTagSHA != "":
		return peeledTagSHA, nil
	case tagSHA != "":
		return tagSHA, nil
	default:
		return "", fmt.Errorf("ls-refs: ref %q not found", ref)
	}
}

// PackBuildEntry is used by BuildPackfile to construct valid Git v2 packfiles
// (primarily for unit tests and local fixtures).
type PackBuildEntry struct {
	Type    ObjectType
	Data    []byte
	BaseIdx int    // for TypeOfsDelta: index of earlier entry in slice
	BaseOID string // for TypeRefDelta: 40-char hex base OID
}

// BuildPackfile builds a valid Git v2 packfile containing entries.
func BuildPackfile(entries []PackBuildEntry) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteString("PACK")
	_ = binary.Write(&buf, binary.BigEndian, uint32(2))
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(entries)))

	offsets := make([]int64, len(entries))
	for i, e := range entries {
		offsets[i] = int64(buf.Len())
		size := uint64(len(e.Data))
		first := byte((uint8(e.Type) & 0x7) << 4)
		first |= byte(size & 0x0f)
		size >>= 4
		if size > 0 {
			first |= 0x80
		}
		buf.WriteByte(first)
		for size > 0 {
			b := byte(size & 0x7f)
			size >>= 7
			if size > 0 {
				b |= 0x80
			}
			buf.WriteByte(b)
		}

		switch e.Type {
		case TypeOfsDelta:
			neg := offsets[i] - offsets[e.BaseIdx]
			if neg <= 0 {
				return nil, fmt.Errorf("invalid ofs_delta base index %d for entry %d", e.BaseIdx, i)
			}
			// Encode negative offset in Git's big-endian modified varint format.
			var enc []byte
			enc = append(enc, byte(neg&0x7f))
			neg >>= 7
			for neg > 0 {
				neg--
				enc = append(enc, byte(0x80|(neg&0x7f)))
				neg >>= 7
			}
			for j := len(enc) - 1; j >= 0; j-- {
				buf.WriteByte(enc[j])
			}
		case TypeRefDelta:
			rawOID, err := hex.DecodeString(e.BaseOID)
			if err != nil || len(rawOID) != 20 {
				return nil, fmt.Errorf("invalid ref_delta base oid %q", e.BaseOID)
			}
			buf.Write(rawOID)
		}

		zw := zlib.NewWriter(&buf)
		if _, err := zw.Write(e.Data); err != nil {
			return nil, err
		}
		if err := zw.Close(); err != nil {
			return nil, err
		}
	}

	sum := sha1.Sum(buf.Bytes())
	buf.Write(sum[:])
	return buf.Bytes(), nil
}
