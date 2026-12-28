package web

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/net/html"

	"github.com/pklnx/archivum/internal/mime"
)

func checkScanner(t *testing.T, doc string) {
	t.Helper()
	checkWHATWGScanner(t, doc)
	for _, markup := range []bool{false, true} {
		z := html.NewTokenizer(strings.NewReader(doc))
		s := htmlScanner{doc: doc}
		wasScript := false
		for off := 0; ; {
			tt := z.Next()
			k := s.next()
			inScript := wasScript
			wasScript = false
			var want htmlTokenKind
			switch tt {
			case html.TextToken:
				want = htmlText
			case html.StartTagToken, html.SelfClosingTagToken:
				want = htmlStartTag
			case html.EndTagToken:
				want = htmlEndTag
			case html.CommentToken:
				want = htmlComment
			case html.DoctypeToken:
				want = htmlDoctype
			}
			if k != want {
				t.Fatalf("%q (markup=%v) at %d: kind %d, want %v", doc, markup, off, k, tt)
			}
			if tt == html.ErrorToken {
				break
			}
			off += len(z.Raw())
			if s.end != off {
				// The sole token-boundary difference between the HTML standard
				// and x/net/html: 13.2.5.23 (a "<" in escaped script data
				// followed by neither an ASCII letter nor "/").
				if inScript && k == htmlText && off == xnetScriptEnd(doc, s.start) {
					break
				}
				t.Fatalf("%q (markup=%v): %v ends at %d, want %d", doc, markup, tt, s.end, off)
			}
			if want == htmlStartTag {
				name, _ := z.TagName()
				wasScript = string(name) == "script"
				if markup && string(name) == "noscript" {
					z.NextIsNotRawText()
				}
				if markup && s.isTag("noscript") {
					s.raw = ""
				}
			}
		}
	}
}

// xnetScriptEnd is scriptEnd with x/net/html's 13.2.5.23 transition (leaving
// escaped script data on a "<" followed by neither an ASCII letter nor "/"),
// used only to verify that FuzzHTMLScanner's sole exception is 13.2.5.23.
func xnetScriptEnd(d string, i int) int {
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
			st = data
		}
		dashes = 0
	}
	return len(d)
}

// checkWHATWGScanner compares htmlScanner against a literal byte-by-byte
// state machine of the HTML standard's tokenization states (13.2.5), with no
// index-jumping shortcuts and no exceptions.
func checkWHATWGScanner(t *testing.T, doc string) {
	t.Helper()
	for _, noscriptMarkup := range []bool{false, true} {
		want := whatwgTokenize(doc, noscriptMarkup)
		s := htmlScanner{doc: doc}
		for idx, w := range want {
			k := s.next()
			if k != w.kind || s.start != w.start || s.end != w.end {
				t.Fatalf("%q (noscriptMarkup=%v) token %d: got (%d, %d..%d), want (%d, %d..%d)",
					doc, noscriptMarkup, idx, k, s.start, s.end, w.kind, w.start, w.end)
			}
			if k == htmlStartTag && noscriptMarkup && s.isTag("noscript") {
				s.raw = ""
			}
		}
		if k := s.next(); k != htmlEnd {
			t.Fatalf("%q (noscriptMarkup=%v): extra token %d at %d..%d", doc, noscriptMarkup, k, s.start, s.end)
		}
	}
}

type whatwgTok struct {
	kind       htmlTokenKind
	start, end int
}

// whatwgTokenize implements the HTML standard's Section 13.2.5 state machine
// byte by byte for HTML content (outside foreign content). Note: "</>" emits
// htmlComment here to match x/net/html and preambleOffset (in the standard
// "</>" emits nothing and returns to Data state at the exact same offset).
func whatwgTokenize(d string, noscriptMarkup bool) []whatwgTok {
	const (
		stData = iota
		stRCDATA
		stRAWTEXT
		stScriptData
		stPLAINTEXT
		stTagOpen
		stEndTagOpen
		stTagName
		stRCDATALT
		stRCDATAEndTagOpen
		stRCDATAEndTagName
		stRAWTEXTLT
		stRAWTEXTEndTagOpen
		stRAWTEXTEndTagName
		stScriptLT
		stScriptEndTagOpen
		stScriptEndTagName
		stScriptEscapeStart
		stScriptEscapeStartDash
		stScriptEscaped
		stScriptEscapedDash
		stScriptEscapedDashDash
		stScriptEscapedLT
		stScriptEscapedEndTagOpen
		stScriptEscapedEndTagName
		stScriptDoubleEscapeStart
		stScriptDoubleEscaped
		stScriptDoubleEscapedDash
		stScriptDoubleEscapedDashDash
		stScriptDoubleEscapedLT
		stScriptDoubleEscapeEnd
		stBeforeAttrName
		stAttrName
		stAfterAttrName
		stBeforeAttrVal
		stAttrValDQ
		stAttrValSQ
		stAttrValUQ
		stAfterAttrValQ
		stSelfClosing
		stBogusComment
		stMarkupDeclOpen
		stCommentStart
		stCommentStartDash
		stComment
		stCommentLT
		stCommentLTBang
		stCommentLTBangDash
		stCommentLTBangDashDash
		stCommentEndDash
		stCommentEnd
		stCommentEndBang
		stDOCTYPE
	)

	var out []whatwgTok
	textStart := -1
	flushText := func(at int) {
		if textStart >= 0 && at > textStart {
			out = append(out, whatwgTok{htmlText, textStart, at})
		}
		textStart = -1
	}
	addText := func(at int) {
		if textStart < 0 {
			textStart = at
		}
	}
	isSpace := func(c byte) bool {
		return c == '\t' || c == '\n' || c == '\f' || c == '\r' || c == ' '
	}
	lower := func(c byte) byte {
		if 'A' <= c && c <= 'Z' {
			return c + ('a' - 'A')
		}
		return c
	}

	st := stData
	tokStart := 0
	isEndTag := false
	var tagName, lastStartTag, tempBuf []byte

	emitTag := func(end int) {
		flushText(tokStart)
		name := string(tagName)
		kind := htmlStartTag
		if isEndTag {
			kind = htmlEndTag
		}
		out = append(out, whatwgTok{kind, tokStart, end})
		st = stData
		if !isEndTag {
			lastStartTag = append(lastStartTag[:0], tagName...)
			switch name {
			case "title", "textarea":
				st = stRCDATA
			case "style", "xmp", "iframe", "noembed", "noframes":
				st = stRAWTEXT
			case "noscript":
				if !noscriptMarkup {
					st = stRAWTEXT
				}
			case "script":
				st = stScriptData
			case "plaintext":
				st = stPLAINTEXT
			}
		}
	}

	for i := 0; i < len(d); {
		c := d[i]
		switch st {
		case stData:
			if c == '<' {
				tokStart = i
				st = stTagOpen
				i++
			} else {
				addText(i)
				i++
			}
		case stPLAINTEXT:
			addText(i)
			i++
		case stTagOpen:
			switch {
			case c == '!':
				st = stMarkupDeclOpen
				i++
			case c == '/':
				flushText(tokStart)
				st = stEndTagOpen
				i++
			case isASCIIAlpha(c):
				flushText(tokStart)
				isEndTag = false
				tagName = tagName[:0]
				st = stTagName // reconsume
			case c == '?':
				flushText(tokStart)
				st = stBogusComment // reconsume
			default:
				addText(tokStart)
				st = stData // reconsume
			}
		case stEndTagOpen:
			switch {
			case isASCIIAlpha(c):
				flushText(tokStart)
				isEndTag = true
				tagName = tagName[:0]
				st = stTagName // reconsume
			case c == '>':
				flushText(tokStart)
				out = append(out, whatwgTok{htmlComment, tokStart, i + 1})
				st = stData
				i++
			default:
				flushText(tokStart)
				st = stBogusComment // reconsume
			}
		case stTagName:
			switch {
			case isSpace(c):
				st = stBeforeAttrName
				i++
			case c == '/':
				st = stSelfClosing
				i++
			case c == '>':
				emitTag(i + 1)
				i++
			default:
				tagName = append(tagName, lower(c))
				i++
			}
		case stBeforeAttrName:
			switch {
			case isSpace(c):
				i++
			case c == '/', c == '>':
				st = stAfterAttrName // reconsume
			case c == '=':
				st = stAttrName
				i++
			default:
				st = stAttrName // reconsume
			}
		case stAttrName:
			switch {
			case isSpace(c), c == '/', c == '>':
				st = stAfterAttrName // reconsume
			case c == '=':
				st = stBeforeAttrVal
				i++
			default:
				i++
			}
		case stAfterAttrName:
			switch {
			case isSpace(c):
				i++
			case c == '/':
				st = stSelfClosing
				i++
			case c == '=':
				st = stBeforeAttrVal
				i++
			case c == '>':
				emitTag(i + 1)
				i++
			default:
				st = stAttrName // reconsume
			}
		case stBeforeAttrVal:
			switch {
			case isSpace(c):
				i++
			case c == '"':
				st = stAttrValDQ
				i++
			case c == '\'':
				st = stAttrValSQ
				i++
			case c == '>':
				emitTag(i + 1)
				i++
			default:
				st = stAttrValUQ // reconsume
			}
		case stAttrValDQ:
			if c == '"' {
				st = stAfterAttrValQ
			}
			i++
		case stAttrValSQ:
			if c == '\'' {
				st = stAfterAttrValQ
			}
			i++
		case stAttrValUQ:
			switch {
			case isSpace(c):
				st = stBeforeAttrName
				i++
			case c == '>':
				emitTag(i + 1)
				i++
			default:
				i++
			}
		case stAfterAttrValQ:
			switch {
			case isSpace(c):
				st = stBeforeAttrName
				i++
			case c == '/':
				st = stSelfClosing
				i++
			case c == '>':
				emitTag(i + 1)
				i++
			default:
				st = stBeforeAttrName // reconsume
			}
		case stSelfClosing:
			if c == '>' {
				emitTag(i + 1)
				i++
			} else {
				st = stBeforeAttrName // reconsume
			}
		case stBogusComment:
			if c == '>' {
				out = append(out, whatwgTok{htmlComment, tokStart, i + 1})
				st = stData
			}
			i++
		case stMarkupDeclOpen:
			flushText(tokStart)
			switch {
			case strings.HasPrefix(d[i:], "--"):
				st = stCommentStart
				i += 2
			case hasPrefixASCIIFold(d[i:], "doctype"):
				st = stDOCTYPE
				i += 7
			default:
				st = stBogusComment // reconsume (includes <![CDATA[ outside foreign content)
			}
		case stDOCTYPE:
			if c == '>' {
				out = append(out, whatwgTok{htmlDoctype, tokStart, i + 1})
				st = stData
			}
			i++
		case stCommentStart:
			switch c {
			case '-':
				st = stCommentStartDash
				i++
			case '>':
				out = append(out, whatwgTok{htmlComment, tokStart, i + 1})
				st = stData
				i++
			default:
				st = stComment // reconsume
			}
		case stCommentStartDash:
			switch c {
			case '-':
				st = stCommentEnd
				i++
			case '>':
				out = append(out, whatwgTok{htmlComment, tokStart, i + 1})
				st = stData
				i++
			default:
				st = stComment // reconsume
			}
		case stComment:
			switch c {
			case '<':
				st = stCommentLT
			case '-':
				st = stCommentEndDash
			}
			i++
		case stCommentLT:
			switch c {
			case '!':
				st = stCommentLTBang
				i++
			case '<':
				i++
			default:
				st = stComment // reconsume
			}
		case stCommentLTBang:
			if c == '-' {
				st = stCommentLTBangDash
				i++
			} else {
				st = stComment // reconsume
			}
		case stCommentLTBangDash:
			if c == '-' {
				st = stCommentLTBangDashDash
				i++
			} else {
				st = stCommentEndDash // reconsume
			}
		case stCommentLTBangDashDash:
			st = stCommentEnd // reconsume
		case stCommentEndDash:
			if c == '-' {
				st = stCommentEnd
				i++
			} else {
				st = stComment // reconsume
			}
		case stCommentEnd:
			switch c {
			case '>':
				out = append(out, whatwgTok{htmlComment, tokStart, i + 1})
				st = stData
				i++
			case '!':
				st = stCommentEndBang
				i++
			case '-':
				i++
			default:
				st = stComment // reconsume
			}
		case stCommentEndBang:
			switch c {
			case '-':
				st = stCommentEndDash
				i++
			case '>':
				out = append(out, whatwgTok{htmlComment, tokStart, i + 1})
				st = stData
				i++
			default:
				st = stComment // reconsume
			}
		case stRCDATA:
			if c == '<' {
				tokStart = i
				st = stRCDATALT
				i++
			} else {
				addText(i)
				i++
			}
		case stRCDATALT:
			if c == '/' {
				tempBuf = tempBuf[:0]
				st = stRCDATAEndTagOpen
				i++
			} else {
				addText(tokStart)
				st = stRCDATA // reconsume
			}
		case stRCDATAEndTagOpen:
			if isASCIIAlpha(c) {
				isEndTag = true
				tagName = tagName[:0]
				st = stRCDATAEndTagName // reconsume
			} else {
				addText(tokStart)
				st = stRCDATA // reconsume
			}
		case stRCDATAEndTagName:
			if isASCIIAlpha(c) {
				tagName = append(tagName, lower(c))
				tempBuf = append(tempBuf, c)
				i++
				continue
			}
			if string(tagName) == string(lastStartTag) && (isSpace(c) || c == '/' || c == '>') {
				flushText(tokStart)
				switch {
				case isSpace(c):
					st = stBeforeAttrName
					i++
				case c == '/':
					st = stSelfClosing
					i++
				case c == '>':
					emitTag(i + 1)
					i++
				}
				continue
			}
			addText(tokStart)
			st = stRCDATA // reconsume
		case stRAWTEXT:
			if c == '<' {
				tokStart = i
				st = stRAWTEXTLT
				i++
			} else {
				addText(i)
				i++
			}
		case stRAWTEXTLT:
			if c == '/' {
				tempBuf = tempBuf[:0]
				st = stRAWTEXTEndTagOpen
				i++
			} else {
				addText(tokStart)
				st = stRAWTEXT // reconsume
			}
		case stRAWTEXTEndTagOpen:
			if isASCIIAlpha(c) {
				isEndTag = true
				tagName = tagName[:0]
				st = stRAWTEXTEndTagName // reconsume
			} else {
				addText(tokStart)
				st = stRAWTEXT // reconsume
			}
		case stRAWTEXTEndTagName:
			if isASCIIAlpha(c) {
				tagName = append(tagName, lower(c))
				tempBuf = append(tempBuf, c)
				i++
				continue
			}
			if string(tagName) == string(lastStartTag) && (isSpace(c) || c == '/' || c == '>') {
				flushText(tokStart)
				switch {
				case isSpace(c):
					st = stBeforeAttrName
					i++
				case c == '/':
					st = stSelfClosing
					i++
				case c == '>':
					emitTag(i + 1)
					i++
				}
				continue
			}
			addText(tokStart)
			st = stRAWTEXT // reconsume
		case stScriptData:
			if c == '<' {
				tokStart = i
				st = stScriptLT
				i++
			} else {
				addText(i)
				i++
			}
		case stScriptLT:
			switch c {
			case '/':
				tempBuf = tempBuf[:0]
				st = stScriptEndTagOpen
				i++
			case '!':
				addText(tokStart)
				st = stScriptEscapeStart
				i++
			default:
				addText(tokStart)
				st = stScriptData // reconsume
			}
		case stScriptEndTagOpen:
			if isASCIIAlpha(c) {
				isEndTag = true
				tagName = tagName[:0]
				st = stScriptEndTagName // reconsume
			} else {
				addText(tokStart)
				st = stScriptData // reconsume
			}
		case stScriptEndTagName:
			if isASCIIAlpha(c) {
				tagName = append(tagName, lower(c))
				tempBuf = append(tempBuf, c)
				i++
				continue
			}
			if string(tagName) == string(lastStartTag) && (isSpace(c) || c == '/' || c == '>') {
				flushText(tokStart)
				switch {
				case isSpace(c):
					st = stBeforeAttrName
					i++
				case c == '/':
					st = stSelfClosing
					i++
				case c == '>':
					emitTag(i + 1)
					i++
				}
				continue
			}
			addText(tokStart)
			st = stScriptData // reconsume
		case stScriptEscapeStart:
			if c == '-' {
				st = stScriptEscapeStartDash
				i++
			} else {
				st = stScriptData // reconsume
			}
		case stScriptEscapeStartDash:
			if c == '-' {
				st = stScriptEscapedDashDash
				i++
			} else {
				st = stScriptData // reconsume
			}
		case stScriptEscaped:
			switch c {
			case '-':
				st = stScriptEscapedDash
				i++
			case '<':
				tokStart = i
				st = stScriptEscapedLT
				i++
			default:
				addText(i)
				i++
			}
		case stScriptEscapedDash:
			switch c {
			case '-':
				st = stScriptEscapedDashDash
				i++
			case '<':
				tokStart = i
				st = stScriptEscapedLT
				i++
			default:
				addText(i)
				st = stScriptEscaped
				i++
			}
		case stScriptEscapedDashDash:
			switch c {
			case '-':
				addText(i)
				i++
			case '<':
				tokStart = i
				st = stScriptEscapedLT
				i++
			case '>':
				addText(i)
				st = stScriptData
				i++
			default:
				addText(i)
				st = stScriptEscaped
				i++
			}
		case stScriptEscapedLT:
			switch {
			case c == '/':
				tempBuf = tempBuf[:0]
				st = stScriptEscapedEndTagOpen
				i++
			case isASCIIAlpha(c):
				addText(tokStart)
				tempBuf = tempBuf[:0]
				st = stScriptDoubleEscapeStart // reconsume
			default:
				addText(tokStart)
				st = stScriptEscaped // reconsume (13.2.5.23)
			}
		case stScriptEscapedEndTagOpen:
			if isASCIIAlpha(c) {
				isEndTag = true
				tagName = tagName[:0]
				st = stScriptEscapedEndTagName // reconsume
			} else {
				addText(tokStart)
				st = stScriptEscaped // reconsume
			}
		case stScriptEscapedEndTagName:
			if isASCIIAlpha(c) {
				tagName = append(tagName, lower(c))
				tempBuf = append(tempBuf, c)
				i++
				continue
			}
			if string(tagName) == string(lastStartTag) && (isSpace(c) || c == '/' || c == '>') {
				flushText(tokStart)
				switch {
				case isSpace(c):
					st = stBeforeAttrName
					i++
				case c == '/':
					st = stSelfClosing
					i++
				case c == '>':
					emitTag(i + 1)
					i++
				}
				continue
			}
			addText(tokStart)
			st = stScriptEscaped // reconsume
		case stScriptDoubleEscapeStart:
			switch {
			case isASCIIAlpha(c):
				tempBuf = append(tempBuf, lower(c))
				addText(i)
				i++
			case isSpace(c), c == '/', c == '>':
				addText(i)
				if string(tempBuf) == "script" {
					st = stScriptDoubleEscaped
				} else {
					st = stScriptEscaped
				}
				i++
			default:
				st = stScriptEscaped // reconsume
			}
		case stScriptDoubleEscaped:
			switch c {
			case '-':
				addText(i)
				st = stScriptDoubleEscapedDash
				i++
			case '<':
				addText(i)
				st = stScriptDoubleEscapedLT
				i++
			default:
				addText(i)
				i++
			}
		case stScriptDoubleEscapedDash:
			switch c {
			case '-':
				addText(i)
				st = stScriptDoubleEscapedDashDash
				i++
			case '<':
				addText(i)
				st = stScriptDoubleEscapedLT
				i++
			default:
				addText(i)
				st = stScriptDoubleEscaped
				i++
			}
		case stScriptDoubleEscapedDashDash:
			switch c {
			case '-':
				addText(i)
				i++
			case '<':
				addText(i)
				st = stScriptDoubleEscapedLT
				i++
			case '>':
				addText(i)
				st = stScriptData
				i++
			default:
				addText(i)
				st = stScriptDoubleEscaped
				i++
			}
		case stScriptDoubleEscapedLT:
			if c == '/' {
				addText(i)
				tempBuf = tempBuf[:0]
				st = stScriptDoubleEscapeEnd
				i++
			} else {
				st = stScriptDoubleEscaped // reconsume
			}
		case stScriptDoubleEscapeEnd:
			switch {
			case isASCIIAlpha(c):
				tempBuf = append(tempBuf, lower(c))
				addText(i)
				i++
			case isSpace(c), c == '/', c == '>':
				addText(i)
				if string(tempBuf) == "script" {
					st = stScriptEscaped
				} else {
					st = stScriptDoubleEscaped
				}
				i++
			default:
				st = stScriptDoubleEscaped // reconsume
			}
		}
	}

	// EOF handling per Section 13.2.5.
	switch st {
	case stTagOpen, stEndTagOpen,
		stRCDATALT, stRCDATAEndTagOpen, stRCDATAEndTagName,
		stRAWTEXTLT, stRAWTEXTEndTagOpen, stRAWTEXTEndTagName,
		stScriptLT, stScriptEndTagOpen, stScriptEndTagName,
		stScriptEscapedLT, stScriptEscapedEndTagOpen, stScriptEscapedEndTagName:
		addText(tokStart)
		flushText(len(d))
	case stData, stPLAINTEXT, stRCDATA, stRAWTEXT, stScriptData,
		stScriptEscapeStart, stScriptEscapeStartDash,
		stScriptEscaped, stScriptEscapedDash, stScriptEscapedDashDash,
		stScriptDoubleEscapeStart,
		stScriptDoubleEscaped, stScriptDoubleEscapedDash, stScriptDoubleEscapedDashDash,
		stScriptDoubleEscapedLT, stScriptDoubleEscapeEnd:
		flushText(len(d))
	case stBogusComment, stMarkupDeclOpen,
		stCommentStart, stCommentStartDash, stComment,
		stCommentLT, stCommentLTBang, stCommentLTBangDash, stCommentLTBangDashDash,
		stCommentEndDash, stCommentEnd, stCommentEndBang:
		flushText(tokStart)
		out = append(out, whatwgTok{htmlComment, tokStart, len(d)})
	case stDOCTYPE:
		flushText(tokStart)
		out = append(out, whatwgTok{htmlDoctype, tokStart, len(d)})
	case stTagName, stBeforeAttrName, stAttrName, stAfterAttrName,
		stBeforeAttrVal, stAttrValDQ, stAttrValSQ, stAttrValUQ,
		stAfterAttrValQ, stSelfClosing:
		// eof-in-tag: pending text before "<" was already flushed; incomplete tag is dropped.
	}
	return out
}

func TestHTMLScannerEdges(t *testing.T) {
	for _, in := range []string{
		"", "<", "</", "<!", "<?", "</>", "<!-->x", "<!--->x", "<!---->x", "<!--!>x", "<!---!>x", "<!----!>x",
		"<!--a--!>x", "<!--a--!!>x", "<!--a--!-->x", "<!--a--!->x", "<!--a--!--!>x",
		"<!--<!-->x", "<!--<!--!>x", "<!--<!->x-->y", "<!--a---!>x",
		"<!doctype>", "<!DOCTYPE html>", "<!DOCTYPEhtml>", "<!DOCTYPE/a>x", "<!DOCTYPE\"a\">x", "<!DOCTYPE html SYSTEM \"a>b\">x", "<!doctyp>", "<!doctype",
		"<![CDATA[a>b]]>x",
		"<a/>", "<a / >", "<a=\"x>y\">z>", "</a=\"x>y\">z>", "<a x=b\"c>d\">", "</a b=\">\">x>", "<a /b=\">\">x>", "<a a /b=\">\">x>", "<a a / =\"x>y\">z>", "<a =\"x>y\">z>", "<a b=\"c\"=\">\">x>", "<a x=>",
		"<script><!--></script><p>",
		"<script><!---></script><p>",
		"<script><!----!><?<script></script></script><p>",
		"<script><!----!><!x<script></script></script><p>",
		"<script><!----!><1<script></script></script><p>",
		"<script><!--<<script></script></script><p>",
		"<script><!--<><script></script></script><p>",
		"<script><!-- < <script></script></script><p>",
		"<script><!--<!<script></script></script><p>",
		"<script><!--<--></script><p>",
		"<script><!--<SCRIPT></script></SCRIPT><p>",
		"<script><!--<script-->x</script><p>",
		"<script><!--<script<script></script></script><p>",
		"<script><!--</<script></script></script><p>",
		"<script><!--</s<script></script></script><p>",
		"<script><!--<s<script></script></script><p>",
		"<script><!--<script/-->x</script><p>",
		"<script><!--<script></script/-->x</script><p>",
		"<script><!--<script></script><script></script></script><p>",
		"<script><!--</scr",
		"<script><!--</script",
		"<noembed><b></noembed><p>",
		"<noframes><b></noframes><p>",
		"<iframe/><b></iframe><p>",
		"<style/><b></style><p>",
		"<textarea/><b></textarea><p>",
		"<title/><b></title><p>",
		"<xmp/><b></xmp><p>",
		"<noscript><b></noscript><p>",
		"<plaintext><b></plaintext><p>",
	} {
		checkScanner(t, in)
	}
}

func FuzzHTMLScanner(f *testing.F) {
	for _, cases := range neutralizeCases {
		for _, c := range cases {
			f.Add(c.in)
		}
	}
	for _, c := range neutralizeCSSCases {
		f.Add(c.in)
	}
	f.Fuzz(func(t *testing.T, in string) { checkScanner(t, cleanLikeMIME(in)) })
}

func TestHTMLScannerRandom(t *testing.T) {
	pieces := strings.Split(`<|>|/|=|"|'| |-|--|!|<!|<!--|-->|--!>|<!----!>|<?|<1|?|</|<script|<script>|<SCRIPT>|</script>|</SCRIPT>|</script |script|<style>|</style>|</sty|</STYLE/|<title>|</title>|<noscript>|</noscript>|<textarea x>|</textarea>|<plaintext>|<xmp/>|</xmp>|<noembed>|</noembed>|<noframes>|</noframes>|a|x=|<a|</a|<p b=c>|<!DOCTYPE|<!doctype html>|<!DOCTYPE/a>|<!doc|<![CDATA[|]]>|&|`+"\n|\r|\f|ä|<iframe>|</iframe>", "|")
	r := rand.New(rand.NewPCG(1, 2))
	for range 250_000 {
		var b strings.Builder
		for range r.IntN(16) {
			b.WriteString(pieces[r.IntN(len(pieces))])
		}
		checkScanner(t, b.String())
	}
}

// Outputs of servedMailHTML recorded before the scanner and two-pass rewrites
// replaced x/net/html's Tokenizer, the insertion slice and FindAll: every
// existing test table, the newsletter benchmark and mails with inline images.
func TestServedMailHTMLByteIdentity(t *testing.T) {
	want := map[string]string{
		"preamble":        "cc77657fd78da45eaa5b6b09e11c66dd6fca8c2c3fe5e2900bda0b1be40ad208",
		"neutralize":      "2ec7578a22c4e35de8577eaa13e31adf2987c2313f602bd7ca3949af65e312c8",
		"neutralizeCSS":   "4133d63f4fabb2d802106ea3b389643b56d0a50a5be75d0cacf82ff40fb2fb7e",
		"newsletter":      "255f0fd4985fe552a950f490fe9fdebf684bf3cdd9dfc75e9cd5cf2188a441a5",
		"cid-interaction": "cf80a257fb2926c88bd3619b7617fa69ee50bda73d381a786a3bf040ece7f260",
		"cid-budget":      "63f4c4db6325c065342d58c1d8ce5d5702880842d34a8accffd95aab79d0d46a",
		"cid-mixed":       "ccc19d5634fd0d9b869c00aef1266b017e148688a5ccfa0f49510afb38d7b75d",
	}
	parts, open := servedCIDParts(t)
	digest := func(items []string, ps []mime.Part, op func() (io.ReadCloser, error)) string {
		h := sha256.New()
		for _, in := range items {
			out, inl, _ := servedMailHTML(in, ps, op, testAppHosts)
			fmt.Fprintf(h, "%d:%d:%d:", len(out), inl.Inlined, inl.Omitted)
			h.Write([]byte(out))
			h.Write([]byte{0})
		}
		return hex.EncodeToString(h.Sum(nil))
	}

	var pre []string
	for _, c := range preambleCases {
		pre = append(pre, c.in)
	}

	var rules []string
	for k := range neutralizeCases {
		rules = append(rules, k)
	}
	sort.Strings(rules)
	var neut []string
	for _, k := range rules {
		for _, c := range neutralizeCases[k] {
			neut = append(neut, c.in)
		}
	}

	var css []string
	for _, c := range neutralizeCSSCases {
		css = append(css, c.in)
	}

	oldMax := maxInlineBytes
	t.Cleanup(func() { maxInlineBytes = oldMax })
	costA := int64(len(dataPrefix("image/png")) + base64.StdEncoding.EncodedLen(int(parts[1].Size)))
	maxInlineBytes = 2 * costA
	budgetHTML := `<img src="cid:a@x="><img src="cid:b@x="><img src="cid:a@x="><img src="cid:c@x">`
	budgetDigest := digest([]string{budgetHTML}, parts, open)
	maxInlineBytes = oldMax

	corruptRaw := cidMessage(
		`<p><img src="cid:a@x"> <img src="CID:pct%40x"> <img src="cid:%zz@x"> <img src="cid:svg@x"> <img src="cid:bad@x"> <img src="cid:dup@x"> acid:keep</p>`,
		inlinePart{"image/png", "a@x", "\x89PNG-1"},
		inlinePart{"image/jpeg", "pct@x", "\xff\xd8\xff-2"},
		inlinePart{"image/png", "%zz@x", "\x89PNG-3"},
		inlinePart{"image/svg+xml", "svg@x", "<svg/>"},
		inlinePart{"image/png", "bad@x", "will-corrupt"},
		inlinePart{"image/webp", "dup@x", "RIFF-first"},
		inlinePart{"image/png", "dup@x", "second"},
	)
	corruptRaw = strings.Replace(corruptRaw, base64.StdEncoding.EncodeToString([]byte("will-corrupt")), "!!!*corrupt", 1)
	cm := mime.Parse(strings.NewReader(corruptRaw))
	cOpen := func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(corruptRaw)), nil }

	cidInteraction := []string{
		`<template cid:a@x= shadowrootmode=closed><a cid:b@x=/href=/api/x style="background:url(cid:c@x)"><img src="cid:missing">`,
		`<!DOCTYPE html><!-- pre --><style>.h{background:url(cid:a@x=);mask:image-set("https://x/a" 1x)}</style><a href="https://news.example/" rel=noopener>x</a>`,
	}

	got := map[string]string{
		"preamble":        digest(pre, nil, nil),
		"neutralize":      digest(neut, nil, nil),
		"neutralizeCSS":   digest(css, nil, nil),
		"newsletter":      digest([]string{benchNewsletter()}, nil, nil),
		"cid-interaction": digest(cidInteraction, parts, open),
		"cid-budget":      budgetDigest,
		"cid-mixed":       digest([]string{cm.HTML}, cm.Parts, cOpen),
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("%s: digest %s, want %s", k, got[k], w)
		}
	}
}

func distinctAttrs(n int) string {
	var b strings.Builder
	for i := 0; b.Len() < n; i++ {
		b.WriteString(strconv.FormatInt(int64(i), 36))
		b.WriteByte(' ')
	}
	return b.String()
}

func allocatedBytes(fn func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestServedMailHTMLMemory(t *testing.T) {
	const bodySize = 4<<20 - 200
	const mib = 1 << 20

	imgRaw := cidMessage(`<p>x</p><img src="cid:a">`, inlinePart{"image/png", "a", strings.Repeat("\x89", 7_400_000)})
	imgMsg := mime.Parse(strings.NewReader(imgRaw))
	imgOpen := func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(imgRaw)), nil }

	cases := []struct {
		name  string
		html  string
		parts []mime.Part
		open  func() (io.ReadCloser, error)
		limit uint64
	}{
		{
			name:  "many attributes",
			html:  "<a " + distinctAttrs(bodySize) + ">",
			limit: 48 * mib,
		},
		{
			name:  "preamble comment and doctype",
			html:  "<!--" + strings.Repeat("x", bodySize/2) + "--><!DOCTYPE html><a " + distinctAttrs(bodySize/2) + ">",
			limit: 48 * mib,
		},
		{
			name:  "css functions",
			html:  "<style>" + strings.Repeat("a(", bodySize/2) + "</style>",
			limit: 48 * mib,
		},
		{
			name:  "attribute renames",
			html:  "<a " + strings.Repeat("rel ", bodySize/4) + ">",
			limit: 48 * mib,
		},
		{
			name:  "cid references",
			html:  strings.Repeat("cid:a ", bodySize/6),
			limit: 128 * mib,
		},
		{
			name:  "inline image",
			html:  imgMsg.HTML,
			parts: imgMsg.Parts,
			open:  imgOpen,
			limit: 96 * mib,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var out string
			alloc := allocatedBytes(func() {
				var err error
				out, _, err = servedMailHTML(c.html, c.parts, c.open, testAppHosts)
				if err != nil {
					t.Fatal(err)
				}
			})
			if len(out) == 0 {
				t.Fatal("empty output")
			}
			if alloc > c.limit {
				t.Errorf("allocated %.1f MiB, limit %.1f MiB", float64(alloc)/mib, float64(c.limit)/mib)
			}
		})
	}
}
