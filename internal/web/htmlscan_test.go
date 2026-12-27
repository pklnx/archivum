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
	for _, markup := range []bool{false, true} {
		z := html.NewTokenizer(strings.NewReader(doc))
		s := htmlScanner{doc: doc}
		for off := 0; ; {
			tt := z.Next()
			k := s.next()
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
				t.Fatalf("%q (markup=%v): %v ends at %d, want %d", doc, markup, tt, s.end, off)
			}
			if want == htmlStartTag {
				name, _ := z.TagName()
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

func TestHTMLScannerEdges(t *testing.T) {
	for _, in := range []string{
		"", "<", "</", "<!", "<?", "</>", "<!-->x", "<!--->x", "<!---->x", "<!--!>x", "<!---!>x", "<!----!>x",
		"<!--a--!>x", "<!--a--!!>x", "<!--a--!-->x", "<!--a--!->x", "<!--a--!--!>x",
		"<!doctype>", "<!DOCTYPE html>", "<!DOCTYPEhtml>", "<!DOCTYPE html SYSTEM \"a>b\">x", "<!doctyp>", "<!doctype",
		"<a/>", "<a / >", "<a /b=\">\">x>", "<a a /b=\">\">x>", "<a a / =\"x>y\">z>", "<a =\"x>y\">z>", "<a b=\"c\"=\">\">x>", "<a x=>",
		"<script><!--></script><p>",
		"<script><!---></script><p>",
		"<script><!--<<script></script></script><p>",
		"<script><!-- < <script></script></script><p>",
		"<script><!--<!<script></script></script><p>",
		"<script><!--<--></script><p>",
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
	pieces := strings.Split(`<|>|/|=|"|'| |-|--|!|<!|<!--|-->|--!>|?|</|<script|<script>|</script>|</script |script|<style>|</style>|</sty|</STYLE/|<title>|</title>|<noscript>|</noscript>|<textarea x>|</textarea>|<plaintext>|<xmp/>|</xmp>|<noembed>|</noembed>|<noframes>|</noframes>|a|x=|<a|<p b=c>|<!DOCTYPE|<!doctype html>|<!doc|&|`+"\n|\r|\f|ä|<iframe>|</iframe>", "|")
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
