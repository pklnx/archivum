package web

import "strings"

// htmlTokenKind is the kind of a token of htmlScanner.
type htmlTokenKind uint8

const (
	htmlEnd htmlTokenKind = iota // the end of the document, or a tag it cuts off
	htmlText
	htmlStartTag
	htmlEndTag
	htmlComment
	htmlDoctype
)

// htmlScanner finds the tokens of doc as the HTML standard tokenizes HTML
// outside foreign content: the same bytes and kinds as x/net/html's
// Tokenizer, except in 13.2.5.23 where x/net/html leaves the escaped script
// state at a "<" not followed by an ASCII letter or "/". It keeps nothing of
// a token, so a tag with a million attributes costs no memory
// (FuzzHTMLScanner compares the two).
type htmlScanner struct {
	doc        string
	start, end int    // the current token
	raw        string // the element whose raw text comes next
	attrs      int    // the attributes of the current tag, repeated ones too
}

// next moves to the next token.
func (z *htmlScanner) next() htmlTokenKind {
	d := z.doc
	z.start = z.end
	z.attrs = 0
	if z.raw != "" {
		raw := z.raw
		z.raw = ""
		if z.end = rawTextEnd(d, z.start, raw); z.end > z.start {
			return htmlText
		}
	}
	for i := z.start; ; {
		j := strings.IndexByte(d[i:], '<')
		if j < 0 || i+j+1 >= len(d) {
			z.end = len(d)
			if z.end > z.start {
				return htmlText
			}
			return htmlEnd
		}
		i += j
		c := d[i+1]
		if !isASCIIAlpha(c) && c != '/' && c != '!' && c != '?' {
			i++
			continue
		}
		if i > z.start {
			z.end = i
			return htmlText
		}
		return z.markup(c)
	}
}

// markup is next for a token that starts with "<" and c.
func (z *htmlScanner) markup(c byte) htmlTokenKind {
	d, i := z.doc, z.start+2
	closeAngle := func(i int) int {
		if j := strings.IndexByte(d[i:], '>'); j >= 0 {
			return i + j + 1
		}
		return len(d)
	}
	switch {
	case c == '!' && strings.HasPrefix(d[i:], "--"):
		z.end = commentEnd(d, i+2)
		return htmlComment
	case c == '!' && hasPrefixASCIIFold(d[i:], "doctype"):
		z.end = closeAngle(i)
		return htmlDoctype
	case c == '!' || c == '?':
		z.end = closeAngle(i)
		return htmlComment
	case c == '/' && i >= len(d):
		z.end = len(d)
		return htmlText
	case c == '/' && !isASCIIAlpha(d[i]):
		z.end = closeAngle(i)
		return htmlComment
	}
	kind := htmlStartTag
	if c == '/' {
		kind = htmlEndTag
	}
	e, attrs, ok := tagEnd(d, i)
	z.end, z.attrs = e, attrs
	if !ok {
		return htmlEnd
	}
	if kind == htmlStartTag {
		for _, n := range htmlRawElements {
			if z.isTag(n) {
				z.raw = n
			}
		}
	}
	return kind
}

// isTag reports whether the current start tag's name is name (lowercase).
func (z *htmlScanner) isTag(name string) bool {
	e := z.start + 1 + len(name)
	return e < z.end && hasPrefixASCIIFold(z.doc[z.start+1:], name) && isTagNameEnd(z.doc[e])
}

var htmlRawElements = [...]string{
	"iframe", "noembed", "noframes", "noscript", "plaintext", "script", "style", "textarea", "title", "xmp",
}

func skipHTMLSpace(d string, i int) int {
	for i < len(d) && attrClassOf(d[i]) == clsSpace {
		i++
	}
	return i
}

// tagEnd returns the offset after the ">" of the tag whose name d[i] is in,
// and how many attributes it has, repeated ones too.
func tagEnd(d string, i int) (end, attrs int, ok bool) {
	for i < len(d) && !isTagNameEnd(d[i]) {
		i++
	}
	for {
		if i = skipHTMLSpace(d, i); i >= len(d) {
			return len(d), attrs, false
		}
		if d[i] == '>' {
			return i + 1, attrs, true
		}
		if d[i] != '/' {
			attrs++
		}
		if d[i] == '=' {
			i++ // a name that starts with "="
		}
		for i < len(d) && !isAttrNameEnd(d[i]) {
			i++
		}
		if i = skipHTMLSpace(d, i); i >= len(d) {
			return len(d), attrs, false
		}
		if d[i] == '/' {
			i++
			continue
		}
		if d[i] != '=' {
			continue
		}
		if i = skipHTMLSpace(d, i+1); i >= len(d) {
			return len(d), attrs, false
		}
		switch q := d[i]; q {
		case '>':
		case '"', '\'':
			j := strings.IndexByte(d[i+1:], q)
			if j < 0 {
				return len(d), attrs, false
			}
			i += j + 2
		default:
			for i < len(d) && d[i] != '>' && attrClassOf(d[i]) != clsSpace {
				i++
			}
		}
	}
}

// commentEnd returns the end of the comment whose data starts at d[i].
func commentEnd(d string, i int) int {
	dashes, first := 0, true
	for ; i < len(d); i++ {
		switch c := d[i]; {
		case c == '-':
			dashes++
			continue
		case c == '>' && (dashes >= 2 || first):
			return i + 1
		case c == '!' && dashes >= 2:
			if i++; i >= len(d) {
				return i
			}
			if d[i] == '>' {
				return i + 1
			}
			if d[i] == '-' {
				dashes, first = 1, false
				continue
			}
		}
		dashes, first = 0, false
	}
	return i
}

// rawEndTag reports whether "</name" and an end of the name are at d[i:];
// cut: d ends before that is known.
func rawEndTag(d string, i int, name string) (ok, cut bool) {
	if i+2 > len(d) || d[i:i+2] != "</" {
		return false, false
	}
	for k := 0; k <= len(name); k++ {
		if i+2+k >= len(d) {
			return false, true
		}
		c := d[i+2+k]
		if k == len(name) {
			return isTagNameEnd(c), false
		}
		if c|0x20 != name[k] {
			return false, false
		}
	}
	return false, false
}

// rawTextEnd returns the end of the raw text of an element name at d[i:].
func rawTextEnd(d string, i int, name string) int {
	if name == "plaintext" {
		return len(d)
	}
	if name == "script" {
		return scriptEnd(d, i)
	}
	for {
		j := strings.IndexByte(d[i:], '<')
		if j < 0 {
			return len(d)
		}
		i += j
		if ok, _ := rawEndTag(d, i, name); ok {
			return i
		}
		i++
	}
}

// scriptEnd is rawTextEnd for a script: a "</script>" inside "<!--" and
// "<script" does not end it. The states are those of the HTML spec
// (13.2.5.4 and 13.2.5.15 to 13.2.5.31); unlike x/net/html, a "<" in the
// escaped state followed by neither an ASCII letter nor "/" stays escaped
// (13.2.5.23).
func scriptEnd(d string, i int) int {
	const name = "script"
	const (
		data = iota
		escaped
		double
	)
	st, dashes := data, 0
	for i < len(d) {
		c := d[i]
		if st == data {
			j := strings.IndexByte(d[i:], '<')
			if j < 0 {
				return len(d)
			}
			i += j
			switch {
			case strings.HasPrefix(d[i:], "<!--"):
				i += 4
				st, dashes = escaped, 2
			case strings.HasPrefix(d[i:], "</"):
				ok, cut := rawEndTag(d, i, name)
				if ok {
					return i
				}
				if cut {
					return len(d)
				}
				i += 2
			default:
				i++
			}
			continue
		}
		switch {
		case c == '-':
			dashes = min(dashes+1, 2)
			i++
			continue
		case c == '>' && dashes == 2:
			st = data
			i++
			continue
		case c != '<':
			i++
		case strings.HasPrefix(d[i:], "</"):
			ok, cut := rawEndTag(d, i, name)
			if cut || ok && st == escaped {
				if ok {
					return i
				}
				return len(d)
			}
			i += 2
			if ok {
				i += len(name) + 1
				st = escaped
			}
		case st == double:
			i++
		case i+1 < len(d) && isASCIIAlpha(d[i+1]):
			i++
			if hasPrefixASCIIFold(d[i:], name) && i+len(name) < len(d) && isTagNameEnd(d[i+len(name)]) {
				i += len(name) + 1
				st = double
			}
		default:
			i++
		}
		dashes = 0
	}
	return len(d)
}
