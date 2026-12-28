package web

import (
	"strings"

	"golang.org/x/net/html"
)

// Chromium and WebKit send the archive's origin with some of the images a
// document's CSS loads (background-image, list-style-image, border-image,
// mask-image, shape-outside, SVG fill and so on), whatever the document's
// referrer policy. Chromium 159 and WebKit build 2388 (Playwright 1.65.1)
// send it in Origin with a mask, which they load in cors mode, and send
// neither Referer nor Origin with a background under Referrer-Policy:
// no-referrer (web/e2e/css-images.spec.ts). A cross-origin cors-mode
// request carries Origin under any referrer policy (Fetch standard, "append
// a request `Origin` header"). Chromium 156 (Playwright 1.64.1) also sent
// it in Referer with a background, whatever the policy (measured then:
// neutralizecss_test.go, docs/reference/security.md). No header, <meta> or
// CSP directive changes that, and img-src governs <img> and CSS images
// alike. So a served mail may not make such requests: neutralizeCSS makes
// every URL in its CSS inert. With "Load remote images" a mail with inline
// SVG or MathML gets no remote images (foreignContent), and for any other
// mail cssCouldFetch checks the served bytes without building a document
// tree and refuses remote images if a tag has too many attributes, if any
// text does not read the same as markup, or if any CSS could still load
// something (remoteImagesRefusal).

// neutralizeURLPrefix goes in front of every URL the tokenizer reports
// (cssURLStart): the URL becomes a data: URL that loads nothing, and the
// declaration stays valid, so a shorthand keeps its other values.
const neutralizeURLPrefix = "data:,"

// neutralizeFuncMark goes before the "(" of every function the tokenizer
// reports (cssFuncBreak): an unknown function, so the browser drops that
// declaration (or, in a selector or at-rule prelude, that rule).
const neutralizeFuncMark = "_"

// cssAttrNames are the attributes whose values neutralizeCSS reads as CSS:
// style, and the SVG presentation attributes (SVG 2, section 6.6, and
// Chromium's map of them, with the geometry properties), on any element.
// Outside SVG and MathML (which foreignContent refuses for remote images),
// only style attributes carry CSS, and cssCouldFetch checks every one.
var cssAttrNames = func() map[string]bool {
	m := map[string]bool{}
	for _, n := range strings.Fields(`style
		alignment-baseline baseline-shift buffered-rendering clip clip-path clip-rule color
		color-interpolation color-interpolation-filters color-rendering cursor direction display
		dominant-baseline fill fill-opacity fill-rule filter flood-color flood-opacity font-family
		font-size font-size-adjust font-stretch font-style font-variant font-weight image-rendering
		letter-spacing lighting-color marker marker-end marker-mid marker-start mask mask-type opacity
		overflow paint-order pointer-events shape-rendering stop-color stop-opacity stroke
		stroke-dasharray stroke-dashoffset stroke-linecap stroke-linejoin stroke-miterlimit
		stroke-opacity stroke-width text-anchor text-decoration text-overflow text-rendering
		transform transform-origin unicode-bidi vector-effect visibility white-space word-spacing
		writing-mode gradienttransform patterntransform x y width height cx cy r rx ry d`) {
		m[n] = true
	}
	return m
}()

// neutralizeCSS returns doc with neutralizeURLPrefix inserted before every
// URL start and neutralizeFuncMark before every function break the CSS
// tokenizer reports (cssurl.go), in the values of cssAttrNames on every
// start tag and in the raw text of every <style>. An insertion right after
// a character reference without ";" (as in url(&quot/x&quot)) starts with
// ";", which ends the reference as it was, so it decodes as before. Nothing
// else changes. A doc without such a URL or function is returned as is,
// without a copy.
//
// It walks doc with htmlScanner, which keeps nothing of a token and models
// no tree construction: after <noscript> it reads markup, as the sandboxed
// frame does with scripting off; where the browser ignores a raw text start
// tag, inside SVG and MathML <style>, or after a character reference that an
// insertion would change, the browser's CSS can differ from what the rewrite
// saw. The rewrite only keeps legitimate mail looking as it should; the
// guarantee is the refusal of remote images (remoteImagesRefusal:
// foreignContent, then cssCouldFetch).
//
// The insertions hold no white space, "/", "<", ">", "=", quote or "&", and
// every inserted byte is valid in a tag name, an attribute name, an
// attribute value of any kind and in text. So wherever one lands, in the
// browser's view too, it only lengthens the token it lands in: it never
// ends a token, starts one or changes its type. No name that neutralizeHTML
// renames, and no element name with meaning, contains "_", ";" or "data:,",
// so neutralizeHTML stays a fixpoint on the result (FuzzServedMailHTML).
func neutralizeCSS(doc string) string {
	return insertInto(doc, func(insert func(at int, text string)) {
		z := htmlScanner{doc: doc}
		style := false
		for {
			k := z.next()
			if k == htmlEnd {
				return
			}
			start, wasStyle := z.start, style
			style = false
			switch k {
			case htmlStartTag:
				style = z.raw == "style"
				if z.raw == "noscript" {
					z.raw = ""
				}
				forEachAttrValue(doc[start:z.end], func(name string, vs, ve int) {
					if cssAttrNames[name] {
						cssInsertions(insert, doc[start+vs:start+ve], true, start+vs)
					}
				})
			case htmlText:
				if wasStyle {
					cssInsertions(insert, doc[start:z.end], false, start)
				}
			}
		}
	})
}

// cssInsertions inserts into the CSS in s, which starts at offset base.
func cssInsertions(insert func(at int, text string), s string, refs bool, base int) {
	scanCSS(s, refs, false, func(r cssReport) bool {
		text := neutralizeFuncMark
		if r.kind == cssURLStart {
			text = neutralizeURLPrefix
			if r.at.bare {
				text = ";" + neutralizeURLPrefix
			}
		}
		insert(base+r.at.off, text)
		return true
	})
}

// forEachAttrValue calls fn with the lowercase name and the value's span
// (relative to tag) of every attribute that has a value, in the raw bytes
// of a start tag ("<name ...>"). It follows the HTML spec's tag name state
// and attribute states, which do not depend on context within a tag;
// character references are left to the caller.
func forEachAttrValue(tag string, fn func(name string, vs, ve int)) {
	i := 1
	for i < len(tag) && !isTagNameEnd(tag[i]) {
		i++
	}
	st := stBeforeName
	nameStart, nameEnd := -1, -1
	for ; i < len(tag); i++ {
		c := tag[i]
		cls := attrClassOf(c)
		switch st {
		case stBeforeName:
			switch cls {
			case clsSpace:
			case clsSlash:
				st = stSelfClosing
			case clsGT:
				return
			default:
				st, nameStart = stName, i
			}
		case stName:
			switch cls {
			case clsSpace:
				st, nameEnd = stAfterName, i
			case clsSlash:
				st, nameEnd = stSelfClosing, i
			case clsGT:
				return
			case clsEq:
				st, nameEnd = stBeforeValue, i
			}
		case stAfterName:
			switch cls {
			case clsSpace:
			case clsSlash:
				st = stSelfClosing
			case clsEq:
				st = stBeforeValue
			case clsGT:
				return
			default:
				st, nameStart = stName, i
			}
		case stBeforeValue:
			switch cls {
			case clsSpace:
			case clsDQuote, clsSQuote:
				q := c
				e := strings.IndexByte(tag[i+1:], q)
				if e < 0 {
					return // cut off: the tag does not end
				}
				fn(strings.ToLower(tag[nameStart:nameEnd]), i+1, i+1+e)
				i += 1 + e
				st = stAfterQuoted
			case clsGT:
				return
			default:
				e := i
				for e < len(tag) && attrClassOf(tag[e]) != clsSpace && tag[e] != '>' {
					e++
				}
				fn(strings.ToLower(tag[nameStart:nameEnd]), i, e)
				i = e - 1
				st = stBeforeName
			}
		case stAfterQuoted, stSelfClosing:
			switch cls {
			case clsSpace:
				st = stBeforeName
			case clsSlash:
				st = stSelfClosing
			case clsGT:
				return
			default:
				st, nameStart = stName, i
			}
		}
	}
}

// foreignContent reports whether doc holds the bytes "<svg" or "<math",
// ASCII case-insensitive, anywhere: in markup, text, comments or attribute
// values alike. It returns "svg" or "math" for the first one, else "".
//
// Inside inline SVG and MathML, foreign elements have presentation
// attributes beyond style, CDATA sections, self-closing tags and HTML
// integration points where the browser reads tags and <style> elements
// differently from HTML tokenization (and where x/net/html diverges from
// browsers as well). Neither neutralizeCSS nor cssCouldFetch models foreign
// content, so a mail with inline SVG or MathML gets no remote images at all
// (handleMessageHTML). The plain byte scan reads no tree, so no parser
// divergence can hide such an element: every SVG or MathML element starts
// with a tag "<svg" or "<math" (the HTML parser lowercases ASCII tag names
// only, and a character reference never makes a tag). It may also match
// where no element is made (a comment, a text "<svg"); that only fails
// closed.
func foreignContent(doc string) string {
	for i := 0; i < len(doc); i++ {
		j := strings.IndexByte(doc[i:], '<')
		if j < 0 {
			return ""
		}
		i += j
		rest := doc[i+1:]
		if asciiPrefixFold(rest, "svg") {
			return "svg"
		}
		if asciiPrefixFold(rest, "math") {
			return "math"
		}
	}
	return ""
}

// asciiPrefixFold reports whether s starts with the lowercase ASCII word w,
// ASCII case-insensitive, as the HTML tokenizer compares tag names.
func asciiPrefixFold(s, w string) bool {
	if len(s) < len(w) {
		return false
	}
	for i := 0; i < len(w); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != w[i] {
			return false
		}
	}
	return true
}

// remoteImagesRefusal returns why handleMessageHTML refuses remote images
// for the served bytes doc, or "" if it allows them: "svg" or "math" for
// inline SVG or MathML (foreignContent), else "css" when cssCouldFetch
// refuses them.
func remoteImagesRefusal(doc string) string {
	if f := foreignContent(doc); f != "" {
		return f
	}
	if cssCouldFetch(doc) {
		return "css"
	}
	return ""
}

// maxCheckedAttrs is how many attributes a tag may have for remote images:
// x/net/html's Tokenizer keeps some 100 bytes of each.
const maxCheckedAttrs = 1000

// cssCouldFetch reports whether remote images must stay off for doc (a mail
// without inline SVG or MathML): its CSS could still load something, or the
// server cannot check it in bounded memory without a document tree.
//
// Outside SVG and MathML, a tag changes how the browser goes on tokenizing
// in one way only: the start tag of a raw text element (title, textarea,
// style, script, xmp, iframe, noembed, noframes, plaintext; noscript is
// read as markup because scripting is off in the frame) switches it to text.
// Where the browser ignores such a start tag depends on tree construction.
// Rather than model where, both plainMarkup and readsAsText require every
// text token to hold only text and complete comments when read once more as
// markup, ending at the same token boundary. Then both readings reach the
// element's end tag in the same state and see the same tags after it, so
// every style attribute and <style> element the browser can apply is one
// cssCouldFetch has read with scanCSS.
//
// plainMarkup checks doc first with htmlScanner (which follows the HTML
// standard and keeps nothing of a token); tokenizerCouldFetch then checks
// style attributes (with character references decoded) and <style> text with
// x/net/html's Tokenizer while walking htmlScanner alongside it, refusing if
// the two disagree on any token's kind or end (as in 13.2.5.23).
func cssCouldFetch(doc string) bool {
	return !plainMarkup(doc) || tokenizerCouldFetch(doc)
}

func scannerTokenKind(tt html.TokenType) htmlTokenKind {
	switch tt {
	case html.TextToken:
		return htmlText
	case html.StartTagToken, html.SelfClosingTagToken:
		return htmlStartTag
	case html.EndTagToken:
		return htmlEndTag
	case html.CommentToken:
		return htmlComment
	case html.DoctypeToken:
		return htmlDoctype
	default:
		return htmlEnd
	}
}

func tokenizerCouldFetch(doc string) bool {
	return tokenizerCouldFetchWith(doc, &htmlScanner{doc: doc})
}

func tokenizerCouldFetchWith(doc string, s *htmlScanner) bool {
	found := false
	check := func(css []byte) {
		scanCSS(string(css), false, false, func(cssReport) bool { found = true; return false })
	}
	z := html.NewTokenizer(strings.NewReader(doc))
	style := false
	for off := 0; !found; {
		tt := z.Next()
		k := s.next()
		if scannerTokenKind(tt) != k {
			return true
		}
		if tt == html.ErrorToken {
			return s.end != len(doc)
		}
		n := len(z.Raw())
		if s.end != off+n {
			return true
		}
		wasStyle := style
		style = false
		switch tt {
		case html.StartTagToken, html.SelfClosingTagToken:
			name, more := z.TagName()
			style = string(name) == "style"
			if s.raw == "noscript" {
				s.raw = ""
			}
			if string(name) == "noscript" {
				z.NextIsNotRawText()
			}
			for more {
				var attr, val []byte
				if attr, val, more = z.TagAttr(); string(attr) == "style" {
					check(val)
				}
			}
		case html.TextToken:
			if !readsAsText(doc[off:], n) {
				return true
			}
			if wasStyle {
				check(z.Text())
			}
		}
		off += n
	}
	return true
}

// readsAsText reports whether the first n bytes of doc, a text token, are
// only text and complete comments when read as markup, and end where a token
// ends.
func readsAsText(doc string, n int) bool {
	if !opensMarkup(doc[:n]) {
		return true
	}
	z := html.NewTokenizer(strings.NewReader(doc))
	for n > 0 {
		switch z.Next() {
		case html.TextToken, html.CommentToken:
			n -= len(z.Raw())
		default:
			return false
		}
	}
	return n == 0
}

// opensMarkup reports whether text has a "<" that starts more than text:
// only an ASCII letter, "/", "!" or "?" after it can start another token
// (HTML spec, tag open state). Ordinary text tokens never have one, so the
// second reading costs nothing there.
func opensMarkup(text string) bool {
	for {
		i := strings.IndexByte(text, '<')
		if i < 0 || i+1 == len(text) {
			return false
		}
		if c := text[i+1]; isASCIIAlpha(c) || c == '/' || c == '!' || c == '?' {
			return true
		}
		text = text[i+1:]
	}
}

// plainMarkup bounds what x/net/html's Tokenizer keeps in cssCouldFetch: no
// tag has more than maxCheckedAttrs attributes, and every text token passes
// the raw text rule under htmlScanner, which keeps nothing.
func plainMarkup(doc string) bool {
	for s := (htmlScanner{doc: doc}); ; {
		k := s.next()
		if s.attrs > maxCheckedAttrs {
			return false
		}
		switch k {
		case htmlEnd:
			return true
		case htmlStartTag:
			if s.raw == "noscript" {
				s.raw = ""
			}
		case htmlText:
			in := htmlScanner{doc: doc, end: s.start}
			for in.end < s.end {
				if k := in.next(); k != htmlText && k != htmlComment {
					return false
				}
			}
			if in.end != s.end {
				return false
			}
		}
	}
}
