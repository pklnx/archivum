package web

import (
	"encoding/base64"
	"io"
	"net/url"
	"strings"

	"github.com/pklnx/archivum/internal/mime"
)

// maxInlineBytes bounds the data: URLs that one HTML view adds for inline
// images, counted per reference. A variable so tests can lower it.
var maxInlineBytes int64 = 10 << 20

// emptyImage replaces a cid: reference that is not inlined: an empty image
// that makes no request and violates no CSP rule.
const emptyImage = "data:,"

// inlineResult is the HTML body with cid: references replaced.
type inlineResult struct {
	HTML    string
	Inlined int // references replaced by an image
	Omitted int // references replaced by emptyImage
}

// inlineImages replaces every cid: reference in html with a data: URL of the
// referenced part, so the sandboxed frame needs no request to show it (its
// img-src has no 'self', and the Fetch Metadata guard refuses image
// requests to the API). Only parts of inlineTypes
// are inlined, within maxInlineBytes in document order; unknown references,
// other types (SVG, HTML, ...), references past the budget and parts that
// cannot be read become emptyImage.
//
// open opens the stored message; it is called only when there is something
// to inline. A read error is logged by the caller and leaves the affected
// references empty: a broken image must not hide the mail.
func inlineImages(html string, parts []mime.Part, open func() (io.ReadCloser, error)) (inlineResult, error) {
	if _, _, ok := nextCID(html); !ok {
		return inlineResult{HTML: html}, nil
	}
	// With duplicate Content-IDs the first part in walk order wins.
	byID := map[string]*mime.Part{}
	for i := range parts {
		p := &parts[i]
		if byID[p.ContentID] == nil && p.ContentID != "" {
			byID[p.ContentID] = p
		}
	}
	// Choose the references to inline before any image bytes are read.
	want := map[int]bool{}
	var total int64
	grow := len(html)
	eachCID(html, byID, func(start, end int, p *mime.Part, cost int64) {
		if p == nil {
			grow += len(emptyImage) - (end - start)
			return
		}
		grow += int(cost) - (end - start)
		if !want[p.Index] {
			want[p.Index] = true
			total += p.Size
		}
	})
	var (
		data    map[int][]byte
		readErr error
	)
	if len(want) > 0 {
		data, readErr = readInline(open, want, total)
	}

	var (
		b       strings.Builder
		res     inlineResult
		encoded = map[int]string{}
		last    int
	)
	b.Grow(grow)
	eachCID(html, byID, func(start, end int, p *mime.Part, _ int64) {
		b.WriteString(html[last:start])
		last = end
		s := ""
		if p != nil {
			// The size must be the one the budget was checked with.
			if d, ok := data[p.Index]; ok && int64(len(d)) == p.Size {
				// The type is an inlineTypes key and the payload base64, so the
				// URL holds only [A-Za-z0-9+/=:;,] and cannot leave its attribute.
				encoded[p.Index] = dataPrefix(p.ContentType) + base64.StdEncoding.EncodeToString(d)
			}
			delete(data, p.Index)
			s = encoded[p.Index]
		}
		if s == "" {
			b.WriteString(emptyImage)
			res.Omitted++
			return
		}
		b.WriteString(s)
		res.Inlined++
	})
	b.WriteString(html[last:])
	res.HTML = b.String()
	return res, readErr
}

// eachCID calls fn for every cid: reference of html, in order, with the part
// to inline for it (and the byte length of its data: URL), or nil.
func eachCID(html string, byID map[string]*mime.Part, fn func(start, end int, p *mime.Part, cost int64)) {
	var used int64
	for off := 0; ; {
		// No word character can follow a match (only a delimiter of nextCID
		// or the end of html), so cutting html after a match is safe for the
		// word-boundary check (\b).
		start, end, ok := nextCID(html[off:])
		if !ok {
			return
		}
		p := lookupCID(byID, html[off+start+len("cid:"):off+end])
		var cost int64
		if p != nil {
			cost = int64(len(dataPrefix(p.ContentType))) + int64(base64.StdEncoding.EncodedLen(int(p.Size)))
			if !inlineTypes[p.ContentType] || used+cost > maxInlineBytes {
				p, cost = nil, 0
			} else {
				used += cost
			}
		}
		fn(off+start, off+end, p, cost)
		off += end
	}
}

// nextCID finds the first cid: URL (RFC 2392) in s: exact equivalent of
// (?i)\bcid:([^"'\s)<>]+), without allocating a match slice. The match is
// consumed whole and never echoed, so its content cannot reach the output.
func nextCID(s string) (start, end int, ok bool) {
	for search := 0; ; {
		j := strings.IndexByte(s[search:], ':')
		if j < 0 {
			return 0, 0, false
		}
		colon := search + j
		search = colon + 1
		if colon < 3 || colon+1 >= len(s) || isCIDEnd(s[colon+1]) {
			continue
		}
		i := colon - 3
		if i > 0 && isWordByte(s[i-1]) {
			continue
		}
		if s[i]|0x20 != 'c' || s[i+1]|0x20 != 'i' || s[i+2]|0x20 != 'd' {
			continue
		}
		e := colon + 2
		for e < len(s) && !isCIDEnd(s[e]) {
			e++
		}
		return i, e, true
	}
}

func isWordByte(c byte) bool {
	return isASCIIAlnum(c) || c == '_'
}

func isCIDEnd(c byte) bool {
	switch c {
	case '"', '\'', '\t', '\n', '\f', '\r', ' ', ')', '<', '>':
		return true
	}
	return false
}

func dataPrefix(contentType string) string { return "data:" + contentType + ";base64," }

// lookupCID finds the part of a cid: URL's value, percent-decoded as RFC 2392
// asks; a value that is not valid percent-encoding is looked up as written.
func lookupCID(byID map[string]*mime.Part, raw string) *mime.Part {
	if id, err := url.PathUnescape(raw); err == nil {
		if p := byID[id]; p != nil {
			return p
		}
	}
	return byID[raw]
}

// readInline reads the parts whose indexes are in want from the stored
// message, at most total decoded bytes.
func readInline(open func() (io.ReadCloser, error), want map[int]bool, total int64) (map[int][]byte, error) {
	f, err := open()
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return mime.InlineParts(f, func(p mime.Part) bool { return want[p.Index] }, total)
}
