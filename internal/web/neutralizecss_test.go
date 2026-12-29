package web

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"golang.org/x/net/html"
)

// cssLoadingProperties are the CSS properties that load an image, as
// measured in Chromium 156: every one sends the archive's origin.
var cssLoadingProperties = []string{
	"background-image", "background", "list-style-image", "list-style", "border-image", "content", "cursor",
	"mask-image", "mask", "-webkit-mask-image", "shape-outside", "clip-path",
}

// neutralizeCSSCases are inputs of neutralizeCSS and their exact outputs.
// survives: cssFetchSurvivors still finds something in the output.
type neutralizeCSSCase struct {
	name, in, want string
	survives       bool
}

var neutralizeCSSCases = func() []neutralizeCSSCase {
	cs := []neutralizeCSSCase{
		{"image-set", `<p style="background-image:image-set(&quot;http://x/a&quot; 1x)">`,
			`<p style="background-image:image-set_(&quot;http://x/a&quot; 1x)">`, false},
		{"-webkit-image-set in style", `<style>.a{background-image:-webkit-image-set("http://x/a" 1x)}</style>`,
			`<style>.a{background-image:-webkit-image-set_("http://x/a" 1x)}</style>`, false},
		{"image-set with url", `<style>.a{background-image:image-set(url(http://x/a) 1x)}</style>`,
			`<style>.a{background-image:image-set_(url(data:,http://x/a) 1x)}</style>`, false},
		{"var with url", `<style>.a{--v:url(http://x/a);background-image:var(--v)}</style>`,
			`<style>.a{--v:url(data:,http://x/a);background-image:var(--v)}</style>`, false},
		{"var with string", `<style>.a{--s:"http://x/a";background-image:image-set(var(--s) 1x)}</style>`,
			`<style>.a{--s:"http://x/a";background-image:image-set_(var(--s) 1x)}</style>`, false},
		{"@function", `<style>@function --f_(--s){result:image-set(var(--s) 1x)}.a{background-image:--f_("http://x/a")}</style>`,
			`<style>@function --f_(--s){result:image-set_(var(--s) 1x)}.a{background-image:--f_("http://x/a")}</style>`, false},
		{"@import", `<style>@import url(http://x/a.css);</style>`, `<style>@import url(data:,http://x/a.css);</style>`, false},
		{"colour and shorthand kept", `<table><tr><td style="background:#036 url(http://x/a) no-repeat;color:rgb(1 2 3)">`,
			`<table><tr><td style="background:#036 url(data:,http://x/a) no-repeat;color:rgb(1 2 3)">`, false},
		{"SVG presentation attributes", `<svg><rect fill="url(http://x/f)" stroke="url('http://x/s')" mask="url(http://x/m)" ` +
			`clip-path="url(http://x/c)" marker-start="url(http://x/k)" filter="url(#f)"/></svg>`,
			`<svg><rect fill="url(data:,http://x/f)" stroke="url('data:,http://x/s')" mask="url(data:,http://x/m)" ` +
				`clip-path="url(data:,http://x/c)" marker-start="url(data:,http://x/k)" filter="url(#f)"/></svg>`, false},
		{"plain SVG style", `<svg><style>.a{fill:url(http://x/a)}</style></svg>`, `<svg><style>.a{fill:url(data:,http://x/a)}</style></svg>`, false},
		{"quot with ;", `<p style="background:url(&quot;http://x/a&quot;)">`, `<p style="background:url(&quot;data:,http://x/a&quot;)">`, false},
		{"reference in the name", `<p style="background:u&#114;l(http://x/a)">`, `<p style="background:u&#114;l(data:,http://x/a)">`, false},
		{"legacy quot without ;", `<p style="background:url(&quot/x&quot)">`, `<p style="background:url(&quot;data:,/x&quot)">`, false},
		{"hex quote without ;", `<p style='background:url(&#x22/x&#x22)'>`, `<p style='background:url(&#x22;data:,/x&#x22)'>`, false},
		{"unquoted value", `<p style=background:url(http://x/a)>`, `<p style=background:url(data:,http://x/a)>`, false},
		{"upper-case name", `<P STYLE="background:url(http://x/a)">`, `<P STYLE="background:url(data:,http://x/a)">`, false},
		{"duplicate style", `<p style="a:url(http://x/1)" style="b:url(http://x/2)">`,
			`<p style="a:url(data:,http://x/1)" style="b:url(data:,http://x/2)">`, false},
		{"style comment markers", `<style><!-- .a{background:url(http://x/a)} --></style>`,
			`<style><!-- .a{background:url(data:,http://x/a)} --></style>`, false},
		{"</styles> does not end the text", `<style>a{}</styles>b{background:url(http://x/a)}</style>`,
			`<style>a{}</styles>b{background:url(data:,http://x/a)}</style>`, false},
		{"self-closing style", `<style/>a{background:url(http://x/a)}</style>`, `<style/>a{background:url(data:,http://x/a)}</style>`, false},
		{"noscript style attribute", `<noscript><p style="background:url(http://x/a)"></noscript>`,
			`<noscript><p style="background:url(data:,http://x/a)"></noscript>`, false},
		{"noscript style element", `<noscript><style>a{background:url(http://x/a)}</style></noscript>`,
			`<noscript><style>a{background:url(data:,http://x/a)}</style></noscript>`, false},
		{"presentation attribute on an HTML element", `<font color="url(http://x/a)">x</font>`, `<font color="url(data:,http://x/a)">x</font>`, false},
		// Comment-split url( in SVG <style>: the rewrite reads "rl(" as an
		// unknown function; the browser joins the text to "url_(", which
		// loads nothing.
		{"comment-split url in SVG style", `<svg><style>.a{fill:u<!--c-->rl(http://x/a)}</style></svg>`,
			`<svg><style>.a{fill:u<!--c-->rl_(http://x/a)}</style></svg>`, false},
		{"CDATA-split url in SVG style", `<svg><style>.a{fill:u<![CDATA[rl(http://x/a)]]>}</style></svg>`,
			`<svg><style>.a{fill:u<![CDATA[rl_(http://x/a)]]>}</style></svg>`, false},
		// Unchanged.
		{"href, src and srcset", `<a href="url(http://x/a)">a</a><img src="url(http://x/b)" srcset="url(http://x/c) 1x">`,
			`<a href="url(http://x/a)">a</a><img src="url(http://x/b)" srcset="url(http://x/c) 1x">`, false},
		{"title and alt", `<img alt="url(http://x/a) and x(" title="image-set(">`, `<img alt="url(http://x/a) and x(" title="image-set(">`, false},
		{"text", `<p>url(http://x/a) image-set(</p>`, `<p>url(http://x/a) image-set(</p>`, false},
		{"title element", `<title>url(http://x/a)</title>`, `<title>url(http://x/a)</title>`, false},
		{"style tag in xmp", `<xmp><style>a{background:url(http://x/a)}</style></xmp>`, `<xmp><style>a{background:url(http://x/a)}</style></xmp>`, false},
		{"end tag attribute", `<p></p style="background:url(http://x/a)">`, `<p></p style="background:url(http://x/a)">`, false},
		{"inlined data URL", `<p style="background:url(data:image/png;base64,AAAA)">`, `<p style="background:url(data:image/png;base64,AAAA)">`, false},
		{"fragment", `<svg><rect fill="url(#g)"/></svg>`, `<svg><rect fill="url(#g)"/></svg>`, false},
		{"listed functions", `<p style="width:calc(100% - 2px);transform:rotate(1deg);color:light-dark(red,blue)">`,
			`<p style="width:calc(100% - 2px);transform:rotate(1deg);color:light-dark(red,blue)">`, false},
		{"preamble", htmlPreamble, htmlPreamble, false},
		// An SVG attribute the rewrite does not read, which the check does.
		{"unknown SVG attribute", `<svg><rect foo="foo(1)"/></svg>`, `<svg><rect foo="foo(1)"/></svg>`, true},
	}
	for _, p := range cssLoadingProperties {
		cs = append(cs,
			neutralizeCSSCase{p + " attribute", `<p style="` + p + `:url(http://x/` + p + `)">`, `<p style="` + p + `:url(data:,http://x/` + p + `)">`, false},
			neutralizeCSSCase{p + " style", `<style>.a{` + p + `:url("http://x/` + p + `")}</style>`, `<style>.a{` + p + `:url("data:,http://x/` + p + `")}</style>`, false})
	}
	return cs
}()

// cssInsertOnly reports whether out is in with only ";data:,", "data:," or
// "_" inserted. Alignments are ambiguous ("url(d" can be followed by the
// input's "d" or by an inserted "data:,"), so it searches all of them.
func cssInsertOnly(in, out string) bool {
	type pos struct{ i, j int }
	seen := map[pos]bool{}
	stack := []pos{{0, 0}}
	for len(stack) > 0 {
		p := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[p] {
			continue
		}
		seen[p] = true
		if p.i == len(in) && p.j == len(out) {
			return true
		}
		if p.i < len(in) && p.j < len(out) && in[p.i] == out[p.j] {
			stack = append(stack, pos{p.i + 1, p.j + 1})
		}
		for _, t := range []string{";" + neutralizeURLPrefix, neutralizeURLPrefix, neutralizeFuncMark} {
			if strings.HasPrefix(out[p.j:], t) {
				stack = append(stack, pos{p.i, p.j + len(t)})
			}
		}
	}
	return false
}

func TestNeutralizeCSS(t *testing.T) {
	for _, c := range neutralizeCSSCases {
		t.Run(c.name, func(t *testing.T) {
			got := neutralizeCSS(c.in)
			if got != c.want {
				t.Fatalf("neutralizeCSS(%q)\n got %q\nwant %q", c.in, got, c.want)
			}
			if !cssInsertOnly(c.in, got) {
				t.Errorf("not insert-only: %q -> %q", c.in, got)
			}
			if again := neutralizeCSS(got); again != got {
				t.Errorf("not idempotent: %q -> %q", got, again)
			}
			// The CSS rewrite adds nothing for the link and frame rewrite.
			if s, was := neutralizeSurvivors(got), neutralizeSurvivors(c.in); len(s) != len(was) {
				t.Errorf("neutralizeSurvivors(%q) = %v, was %v", got, s, was)
			}
			if s := cssFetchSurvivors(got); (len(s) > 0) != c.survives {
				t.Errorf("cssFetchSurvivors(%q) = %v", got, s)
			}
			if c.in == c.want && unsafe.StringData(got) != unsafe.StringData(c.in) {
				t.Errorf("unchanged input %q was copied", c.in)
			}
		})
	}
}

// The check is not vacuous: it finds the remote URL or function in every
// input the rewrite changes, before the rewrite.
func TestCSSFetchSurvivorsOracle(t *testing.T) {
	for _, c := range neutralizeCSSCases {
		// An HTML element's color attribute is not CSS: rewritten, but
		// harmless either way.
		if c.name == "presentation attribute on an HTML element" {
			continue
		}
		if c.in != c.want && len(cssFetchSurvivors(c.in)) == 0 {
			t.Errorf("oracle finds nothing in %q", c.in)
		}
	}
	for _, in := range []string{
		`<math><mi style="background:url(http://x/a)">x</mi></math>`,
		`<math><style>.a{background:url(http://x/a)}</style></math>`,
		`<template><p style="background:url(http://x/a)"></p></template>`,
		`<svg><rect fill="image-set('http://x/a' 1x)"/></svg>`,
	} {
		if len(cssFetchSurvivors(in)) == 0 {
			t.Errorf("oracle finds nothing in %q", in)
		}
	}
}

// cssSVGStyleSurvivors are SVG <style> contents the rewrite cannot see as
// the browser does: the browser's CSS is the direct text children joined,
// with references decoded, while the rewrite reads the raw text. Each one
// leaks the origin without the fix and must be refused on its own.
var cssSVGStyleSurvivors = map[string]string{
	"comment":            `<svg><style>.a{fill:url<!--c-->(http://x/a)}</style></svg>`,
	"comment around":     `<svg><style>.a{fill:u<!--/*-->rl(http://x/a)<!--*/-->}</style></svg>`,
	"CDATA":              `<svg><style>.a{fill:url<![CDATA[(http://x/a)]]>}</style></svg>`,
	"decimal reference":  `<svg><style>.a{fill:url&#40;http://x/a)}</style></svg>`,
	"hex reference":      `<svg><style>.a{fill:url&#x28;http://x/a)}</style></svg>`,
	"processing instr.":  `<svg><style>.a{fill:url<?x?>(http://x/a)}</style></svg>`,
	"child element":      `<svg><style>.a{fill:url<g>zz</g>(http://x/a)}</style></svg>`,
	"select":             `<select><svg><style>.a{fill:url<!--c-->(http://x/a)}</style></svg></select>`,
	"select div":         `<select><div><svg><style>.a{fill:url<!--c-->(http://x/a)}</style></svg></div></select>`,
	"MathML style":       `<math><style>.a{background:url<!--c-->(http://x/a)}</style></math>`,
	"function reference": `<svg><style>.a{fill:image-set&#40;"http://x/a" 1x)}</style></svg>`,
}

func TestCSSFetchSurvivorsSVGStyle(t *testing.T) {
	for name, in := range cssSVGStyleSurvivors {
		served := neutralizeCSS(neutralizeHTML(in, testAppHosts))
		if s := cssFetchSurvivors(served); len(s) == 0 {
			t.Errorf("%s: nothing found in %q", name, served)
		}
	}
}

// cssParserDivergences are mails where x/net/html v0.62.0 builds a
// different tree than Chromium (found in review), so the parse check
// does not see the SVG <style> the browser applies: a <template> inside a
// MathML or SVG integration point ends x/net/html's document, and a
// duplicate attribute with the unquoted value "/" makes x/net/html's
// Tokenizer call the tag self-closing, so the <style> after it lands in the
// HTML namespace. Each one leaked the origin in Chromium 156 after "Load
// remote images"; foreignContent refuses them.
var cssParserDivergences = map[string]string{
	"template in mi":    `<math><mi><template></template></mi></math><svg><style>div{background-image:url<!--c-->(http://x/a)}</style></svg><div>x</div>`,
	"template in mtext": `<math><mtext><template></template></mtext></math><svg><style>div{background-image:url<![CDATA[(]]>http://x/a)}</style></svg><div>x</div>`,
	"template in foreignObject div": `<svg><foreignObject><div><template></template></div></foreignObject></svg>` +
		`<svg><style>div{background-image:url<!--c-->(http://x/a)}</style></svg><div>x</div>`,
	"duplicate attribute slash": `<svg><foreignObject><svg data-x=a data-x=/><style>div{background-image:url<!--c-->(http://x/a)}</style></svg></foreignObject></svg><div>x</div>`,
	"bare duplicate slash":      `<svg><foreignObject><svg data-x data-x=/><style>div{background-image:url<!--c-->(http://x/a)}</style></svg></foreignObject></svg><div>x</div>`,
}

// The divergences are real: the parse check alone finds nothing in their
// served bytes (if x/net/html is fixed, this test says so, and the cases
// stay as regression cases of foreignContent).
func TestCSSParserDivergencesEscapeCheck(t *testing.T) {
	for name, in := range cssParserDivergences {
		served := neutralizeCSS(neutralizeHTML(in, testAppHosts))
		if served != in {
			t.Errorf("%s: the rewrite changed %q to %q", name, in, served)
		}
		if s := cssFetchSurvivors(served); len(s) > 0 {
			t.Logf("%s: the parse check now finds %v", name, s)
		}
		if f := foreignContent(served); f == "" {
			t.Errorf("%s: foreignContent finds nothing in %q", name, served)
		}
	}
}

func TestForeignContent(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{``, ""},
		{`<p>plain</p><img src="https://x/a">`, ""},
		{`<svg>`, "svg"},
		{`<SVG width=1>`, "svg"},
		{`<sVg/>`, "svg"},
		{`<svgx>`, "svg"},
		{`<math>`, "math"},
		{`<MaTh display=block>`, "math"},
		{`<p>x</p><math><mi>1</mi></math><svg>`, "math"},
		{`<p title="<svg">`, "svg"},
		{`<!-- <svg> -->`, "svg"},
		{`text <svg`, "svg"},
		{`</svg></math>`, ""},
		{`&lt;svg&gt; &lt;math&gt;`, ""},
		{`< svg>`, ""},
		{`<sv`, ""},
		{`<mat`, ""},
		{`<s` + "\u017f" + `vg><ſvg><mAth`, "math"},
		{`<<svg`, "svg"},
	} {
		if got := foreignContent(c.in); got != c.want {
			t.Errorf("foreignContent(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// The check skips SVG attributes that are not CSS, so ordinary SVG keeps
// its remote images.
func TestCSSFetchSurvivorsSkips(t *testing.T) {
	for _, in := range []string{
		`<svg xmlns:inkscape="x"><g inkscape:label="Layer(1)" class="bg-[url(x)]" id="a(b)" aria-label="x(" data-x="y(" ` +
			`href="url(x)" xlink:title="Sale(new)" transform="translate(1,2) rotate(3)"/></svg>`,
		`<img alt="url(http://x/a)" src="http://x/b">`,
		`<p title="image-set(">x</p>`,
		`<svg><text>url(http://x/a)</text></svg>`,
	} {
		if s := cssFetchSurvivors(in); len(s) > 0 {
			t.Errorf("%q: %v", in, s)
		}
	}
}

// benchNewsletter is a newsletter of about 300 KB: tables with inline
// styles, a <style> block, images and links.
func benchNewsletter() string {
	var b strings.Builder
	b.WriteString(`<!DOCTYPE html><html><head><style>body{margin:0;font:14px/1.4 Arial,sans-serif}` +
		`.hero{background:#036 url(https://news.example/hero.jpg) center/cover no-repeat}` +
		`@media (max-width:600px){.col{width:100%!important}}</style></head><body>`)
	for b.Len() < 300<<10 {
		b.WriteString(`<table role="presentation" width="100%" style="border-collapse:collapse;background:linear-gradient(#fff,#eee)">` +
			`<tr><td class="hero" style="padding:16px;background-image:url('https://news.example/bg.png');color:rgb(20 20 20)">` +
			`<img src="https://news.example/item.jpg" width="200" alt="Item" style="display:block;width:calc(100% - 8px)">` +
			`<a href="https://news.example/item?id=1&amp;s=2" style="color:#036">Read more</a></td></tr></table>` + "\n")
	}
	b.WriteString(`</body></html>`)
	return b.String()
}

// benchInline is a body at the inline budget: 10 MiB of images as data:
// URLs, about 13.4 MiB of base64, in <img> and in a CSS background.
func benchInline() map[string]string {
	b64 := strings.Repeat("iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2", (10<<20)*4/3/44/2)
	return map[string]string{
		"img": `<p>x</p><img src="data:image/png;base64,` + b64 + `"><img src="data:image/png;base64,` + b64 + `">`,
		"css": `<p>x</p><div style="background:url(data:image/png;base64,` + b64 + `)"></div>` +
			`<style>.a{background:url("data:image/png;base64,` + b64 + `")}</style>`,
	}
}

func BenchmarkCSSCheck(b *testing.B) {
	inputs := map[string]string{"newsletter": benchNewsletter()}
	for k, v := range benchInline() {
		inputs["inline-"+k] = v
	}
	for _, name := range []string{"newsletter", "inline-img", "inline-css"} {
		in := inputs[name]
		served := neutralizeCSS(in)
		b.Run("rewrite/"+name, func(b *testing.B) {
			b.SetBytes(int64(len(in)))
			b.ReportAllocs()
			for b.Loop() {
				neutralizeCSS(in)
			}
		})
		b.Run("check/"+name, func(b *testing.B) {
			b.SetBytes(int64(len(served)))
			b.ReportAllocs()
			for b.Loop() {
				if cssCouldFetch(served) {
					b.Fatal("refused")
				}
			}
		})
	}
}

// cssFetchSurvivorsMax bounds what cssFetchSurvivors returns: one is enough
// to refuse.
const cssFetchSurvivorsMax = 8

// cssFetchSurvivors parses doc as x/net/html does with scripting off (as in
// the sandboxed frame) and returns where its CSS could still load something.
// It serves as the tree-based oracle for FuzzRemoteImagesSuperset and the
// rewrite tests.
func cssFetchSurvivors(doc string) []string {
	root, err := html.ParseWithOptions(strings.NewReader(doc), html.ParseOptionEnableScripting(false))
	if err != nil {
		return []string{"parse error: " + err.Error()}
	}
	var out []string
	check := func(where, css string) {
		scanCSS(css, false, true, func(r cssReport) bool {
			what := "url(" + r.name
			if r.kind == cssFuncBreak {
				what = r.name + "("
			}
			out = append(out, where+": "+what)
			return len(out) < cssFetchSurvivorsMax
		})
	}
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if len(out) >= cssFetchSurvivorsMax {
			return
		}
		if n.Type == html.ElementNode {
			el := n.Data
			if n.Namespace != "" {
				el = n.Namespace + " " + el
			}
			for _, a := range n.Attr {
				key := strings.ToLower(a.Key)
				switch {
				case a.Namespace == "" && key == "style":
					check("<"+el+" style>", a.Val)
				case n.Namespace == "svg" && svgAttrChecked(a.Namespace, key):
					check("<"+el+" "+key+">", a.Val)
				}
			}
			if n.Data == "style" {
				var b strings.Builder
				for c := n.FirstChild; c != nil; c = c.NextSibling {
					if c.Type == html.TextNode {
						b.WriteString(c.Data)
					}
				}
				check("<"+el+">", b.String())
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(root)
	return out
}

func svgAttrChecked(ns, key string) bool {
	if ns != "" || strings.Contains(key, ":") {
		return false
	}
	switch key {
	case "href", "src", "srcset", "id", "class":
		return false
	}
	return !strings.HasPrefix(key, "aria-") && !strings.HasPrefix(key, "data-")
}

func TestRemoteImagesCheckMemory(t *testing.T) {
	const limit = 16 << 20

	var openB strings.Builder
	openB.WriteString("<p>")
	for i := range 450 {
		openB.WriteString("<b x" + strconv.Itoa(i) + ">")
	}
	openB.WriteString("</p>")
	openB.WriteString(strings.Repeat("<p>x</p>", (16<<10)/len("<p>x</p>")))

	var htmlAttrs strings.Builder
	for i := 0; htmlAttrs.Len() < 32<<10; i++ {
		htmlAttrs.WriteString("<html a" + strconv.FormatInt(int64(i), 36) + ">")
	}

	for _, c := range []struct {
		name, in string
	}{
		{"open formatting elements", openB.String()},
		{"repeated html attributes", htmlAttrs.String()},
	} {
		t.Run(c.name, func(t *testing.T) {
			served, _, err := servedMailHTML(c.in, nil, nil, testAppHosts)
			if err != nil {
				t.Fatal(err)
			}
			var got string
			alloc := allocatedBytes(func() {
				got = remoteImagesRefusal(served)
			})
			if got != "" {
				t.Errorf("refused = %q, want empty", got)
			}
			if alloc > limit {
				t.Errorf("allocated %.2f MiB, limit %.2f MiB", float64(alloc)/(1<<20), float64(limit)/(1<<20))
			}
		})
	}
}

var rawRuleElements = []string{
	"title", "style", "script", "textarea", "xmp", "iframe", "noembed", "noframes", "plaintext",
}

const rawRuleSampleCSS = `<p style="mask:url(https://images.example/m)">x</p>`

type rawRuleCase struct {
	name    string
	in      string
	refused bool
}

func rawRuleContextCases() []rawRuleCase {
	contexts := [][2]string{
		{"<frameset>", "</frameset>"},
		{"<select>", "</select>"},
		{"<template><col>", "</template>"},
		{"<template><colgroup>", "</template>"},
		{"<table><colgroup>", "</colgroup></table>"},
		{"<template><tr>", "</template>"},
		{"<table>", "</table>"},
		{"<html><head></head><frameset></frameset>", ""},
		{"", ""},
	}
	var out []rawRuleCase
	for _, c := range contexts {
		for _, e := range rawRuleElements {
			for _, upper := range []bool{false, true} {
				openName := e
				if upper {
					openName = strings.ToUpper(e)
				}
				for _, r := range []struct{ kind, in string }{
					{"tags", c[0] + "<" + openName + ">" + c[1] + rawRuleSampleCSS + "</" + e + ">"},
					{"unfinished comment", c[0] + "<" + openName + "><!--</" + e + ">" + c[1] + "<b title='-->" + rawRuleSampleCSS + "'>"},
					{"ends in </", c[0] + "<" + openName + ">a</</" + e + " x='>" + rawRuleSampleCSS + "'>"},
					{"ends in <!", c[0] + "<" + openName + ">a<!</" + e + " x='>" + rawRuleSampleCSS + "'>"},
					{"ends in <?", c[0] + "<" + openName + ">a<?</" + e + " x='>" + rawRuleSampleCSS + "'>"},
					{"half a tag", c[0] + "<" + openName + ">a<b x='</" + e + " y='>" + rawRuleSampleCSS + "'>"},
				} {
					out = append(out, rawRuleCase{r.kind, r.in, true})
				}
				if e == "plaintext" {
					// <plaintext> runs to the end of the document, so any end tag after it is a tag inside it.
					if c[1] == "" {
						for _, a := range []struct{ kind, in string }{
							{"plaintext text", c[0] + "<" + openName + ">a < b & c"},
							{"plaintext comment", c[0] + "<" + openName + "><!-- a > b -->"},
							{"plaintext ends <", c[0] + "<" + openName + ">a<"},
							{"plaintext empty", c[0] + "<" + openName + ">"},
						} {
							out = append(out, rawRuleCase{a.kind, a.in, false})
						}
					}
					continue
				}
				for _, a := range []struct{ kind, in string }{
					{"text", c[0] + "<" + openName + ">a < b & c</" + e + ">" + c[1] + "<p>x</p>"},
					{"comment", c[0] + "<" + openName + "><!-- a > b --></" + e + ">" + c[1] + "<p>x</p>"},
					{"ends <", c[0] + "<" + openName + ">a<</" + e + ">" + c[1] + "<p>x</p>"},
					{"empty", c[0] + "<" + openName + "></" + e + ">" + c[1] + "<p>x</p>"},
					{"noscript", c[0] + "<noscript><img src=https://images.example/p><" + openName + ">a</" + e + "></noscript>" + c[1]},
				} {
					out = append(out, rawRuleCase{a.kind, a.in, false})
				}
			}
		}
	}
	for _, e := range []string{"title", "style", "script", "xmp"} {
		for _, r := range []struct{ kind, in string }{
			{"doctype in raw text", "<" + e + "><!doctype html></" + e + ">"},
			{"abrupt bang comment", "<" + e + "><!--!></" + e + "><b title='-->" + rawRuleSampleCSS + "'>"},
			{"dash bang comment", "<" + e + "><!---!></" + e + "><b title='-->" + rawRuleSampleCSS + "'>"},
			{"incomplete bang end", "<" + e + "><!--a--!-></" + e + "><b title='-->" + rawRuleSampleCSS + "'>"},
			{"nested colgroup template", "<table><colgroup><template><col><" + e + " a='>'></template>" + rawRuleSampleCSS + "</" + e + " x='>'></table>"},
		} {
			out = append(out, rawRuleCase{r.kind, r.in, true})
		}
		for _, a := range []struct{ kind, in string }{
			{"short comment", "<" + e + "><!--></" + e + ">"},
			{"dash short comment", "<" + e + "><!---></" + e + ">"},
			{"bang closed comment", "<" + e + "><!--a--!></" + e + ">"},
			{"false bang inside comment", "<" + e + "><!-- --!->x--></" + e + ">"},
			{"quoted gt on tags", "<template><col><" + e + " a='>'>plain < 3</" + e + "></template>"},
		} {
			out = append(out, rawRuleCase{a.kind, a.in, false})
		}
	}
	for _, r := range []struct{ kind, in string }{
		{"escaped script lt question", `<script><!----!><?<script></script><!--</script>` + rawRuleSampleCSS + `-->`},
		{"escaped script lt bang", `<script><!----!><!x<script></script><!--</script>` + rawRuleSampleCSS + `-->`},
		{"escaped script lt digit", `<script><!--<1<script>--!></script><!--</script>` + rawRuleSampleCSS + `-->`},
		{"escaped script style", `<script><!----!><?<script></script><!--</script><style>p{mask-image:url(https://images.example/m)}</style><p>x</p>-->`},
	} {
		out = append(out, rawRuleCase{r.kind, r.in, true})
	}
	out = append(out, rawRuleCase{"escaped script comparison", "<script><!--\nif (a < 2) { a = 1; }\n//--></script><p>x</p>", false})
	return out
}

func TestRawTextRuleContexts(t *testing.T) {
	cases := rawRuleContextCases()
	for _, c := range cases {
		served := neutralizeCSS(neutralizeHTML(withPreamble(c.in), testAppHosts))
		got := remoteImagesRefusal(served)
		if c.refused && got != "css" {
			t.Errorf("%s: got %q, want \"css\" for %q", c.name, got, c.in)
		}
		if !c.refused && got != "" {
			t.Errorf("%s: got %q, want empty for %q", c.name, got, c.in)
		}
	}
}

// Each step of cssCouldFetch enforces the raw text rule on its own, so a
// fault in one cannot hide behind the other.
func TestRawTextRuleSteps(t *testing.T) {
	for _, c := range rawRuleContextCases() {
		served := neutralizeCSS(neutralizeHTML(withPreamble(c.in), testAppHosts))
		wantOK := !c.refused
		if got := plainMarkup(served); got != wantOK {
			t.Errorf("plainMarkup(%s %q) = %v, want %v", c.name, c.in, got, wantOK)
		}
		if got := !tokenizerCouldFetch(served); got != wantOK {
			t.Errorf("tokenizerCouldFetch(%s %q) = %v, want %v", c.name, c.in, !got, !wantOK)
		}
	}
	// A script whose full text under 13.2.5.23 is three complete comments
	// passes plainMarkup, and tokenizerCouldFetch still refuses it.
	disagree := neutralizeCSS(neutralizeHTML(withPreamble(`<script><!----!><? <script><!--</script>--></script>`), testAppHosts))
	if !plainMarkup(disagree) {
		t.Fatal("expected plainMarkup to accept three complete comments")
	}
	if !tokenizerCouldFetch(disagree) || remoteImagesRefusal(disagree) != "css" {
		t.Fatal("expected tokenizer disagreement to refuse remote images")
	}
}

func TestRawTextRuleCost(t *testing.T) {
	const limit = 48 << 20
	attrs := distinctAttrs(4<<20 - 128)
	for _, c := range []struct{ name, in string }{
		{"closed tag in title", "<title><a " + attrs + "></title>"},
		{"cut-off tag in title", "<title><a " + attrs},
	} {
		t.Run(c.name, func(t *testing.T) {
			served, _, err := servedMailHTML(c.in, nil, nil, testAppHosts)
			if err != nil {
				t.Fatal(err)
			}
			var got string
			alloc := allocatedBytes(func() {
				got = remoteImagesRefusal(served)
			})
			if got != "css" {
				t.Errorf("refused = %q, want \"css\"", got)
			}
			if alloc > limit {
				t.Errorf("allocated %.1f MiB, limit %.1f MiB", float64(alloc)/(1<<20), float64(limit)/(1<<20))
			}
		})
	}
}

func TestRawTextRuleLinear(t *testing.T) {
	const unit = "<xmp><!--></xmp>"
	run := func(size int) uint64 {
		in := strings.Repeat(unit, size/len(unit))
		served, _, err := servedMailHTML(in, nil, nil, testAppHosts)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		alloc := allocatedBytes(func() {
			got = remoteImagesRefusal(served)
		})
		if got != "" {
			t.Fatalf("size %d: refused %q", size, got)
		}
		return alloc
	}
	a256 := run(256 << 10)
	a512 := run(512 << 10)
	if ratio := float64(a512) / float64(max(a256, 1)); ratio > 2.2 {
		t.Errorf("512 KiB allocated %d bytes, 256 KiB %d bytes (ratio %.2f > 2.2)", a512, a256, ratio)
	}
}

func TestRawTextRuleOrdinaryMail(t *testing.T) {
	const imgRow = `<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr><td style="padding:16px"><img src="https://news.example/hero.jpg" width="600" alt="Hero" style="display:block;border:0"><a href="https://news.example/a?id=1&amp;s=2" style="color:#036">Read more</a></td></tr></table>`
	const css = `body{margin:0;font:14px/1.4 Arial,sans-serif}.a > .b{color:#333}@media (max-width:600px){.col{width:100%!important}}`
	page := func(title, head, body string) string {
		return `<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Transitional//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-transitional.dtd"><html xmlns="http://www.w3.org/1999/xhtml" lang="en"><head><meta http-equiv="Content-Type" content="text/html; charset=utf-8"><meta name="viewport" content="width=device-width"><title>` +
			title + `</title>` + head + `</head><body style="margin:0;padding:0;background:#f4f4f4">` + imgRow + body + `</body></html>`
	}
	word := `<html xmlns:v="urn:schemas-microsoft-com:vml" xmlns:o="urn:schemas-microsoft-com:office:office" xmlns:w="urn:schemas-microsoft-com:office:word" xmlns:m="http://schemas.microsoft.com/office/2004/12/omml" xmlns="http://www.w3.org/TR/REC-html40"><head><meta name=Generator content="Microsoft Word 15 (filtered medium)"><!--[if !mso]><style>v\:* {behavior:url(#default#VML);} o\:* {behavior:url(#default#VML);}</style><![endif]--><style><!--
/* Font Definitions */
@font-face {font-family:"Cambria Math"; panose-1:2 4 5 3 5 4 6 3 2 4;}
/* Style Definitions */
p.MsoNormal, li.MsoNormal {margin:0cm; font-size:11.0pt; font-family:"Calibri",sans-serif;}
@page WordSection1 {size:612.0pt 792.0pt; margin:70.85pt 70.85pt 2.0cm 70.85pt;}
div.WordSection1 {page:WordSection1;}
--></style><!--[if gte mso 9]><xml><o:shapedefaults v:ext="edit" spidmax="1026" /></xml><![endif]--></head><body lang=DE link="#0563C1" vlink="#954F72" style='word-wrap:break-word'><div class=WordSection1><p class=MsoNormal>Hallo,<o:p></o:p></p>` + imgRow + `</div></body></html>`

	type mailShape struct {
		name, html, want string
	}
	shapes := []mailShape{
		// Outlook conditional comments and VML.
		{"Outlook/mso xml in head", page("News", `<!--[if gte mso 9]><xml><o:OfficeDocumentSettings><o:AllowPNG/><o:PixelsPerInch>96</o:PixelsPerInch></o:OfficeDocumentSettings></xml><![endif]-->`, ""), ""},
		{"Outlook/mso style in comment", page("News", `<!--[if mso]><style type="text/css">body,table,td{font-family:Arial!important}</style><![endif]-->`, ""), ""},
		{"Outlook/ghost table", page("News", "", `<!--[if (gte mso 9)|(IE)]><table width="600"><tr><td><![endif]-->`+imgRow+`<!--[if (gte mso 9)|(IE)]></td></tr></table><![endif]-->`), ""},
		{"Outlook/not mso downlevel revealed", page("News", "", `<!--[if !mso]><!-->`+imgRow+`<!--<![endif]-->`), ""},
		{"Outlook/revealed bogus comments", page("News", "", `<![if !mso]>`+imgRow+`<![endif]>`), ""},
		{"Outlook/VML button", page("News", "", `<!--[if mso]><v:roundrect xmlns:v="urn:schemas-microsoft-com:vml" href="https://news.example/" style="height:40px;v-text-anchor:middle;width:200px" arcsize="10%" fillcolor="#036"><w:anchorlock/><center>Go</center></v:roundrect><![endif]-->`), ""},
		{"Outlook/VML background", page("News", "", `<div style="background:url(https://news.example/bg.png)"><!--[if gte mso 9]><v:rect fill="true" stroke="false" style="width:600px"><v:fill type="tile" src="https://news.example/bg.png"/><v:textbox inset="0,0,0,0"><![endif]-->x<!--[if gte mso 9]></v:textbox></v:rect><![endif]--></div>`), ""},
		{"Outlook/conditional comments inside style", page("News", `<style>`+css+`<!--[if mso]> .x{color:red} <![endif]--></style>`, ""), ""},
		{"Outlook/noscript around office xml", page("News", `<!--[if mso]><noscript><xml><o:OfficeDocumentSettings><o:PixelsPerInch>96</o:PixelsPerInch></o:OfficeDocumentSettings></xml></noscript><![endif]-->`, ""), ""},
		// Word, Outlook and Excel HTML exports.
		{"Word/Outlook mail from Word", word, ""},
		{"Word/saved as web page", strings.Replace(word, `</head>`, `<!--[if gte mso 9]><xml><w:WordDocument><w:View>Normal</w:View><w:Compatibility><w:BreakWrappedTables/></w:Compatibility></w:WordDocument></xml><![endif]--><!--[if gte mso 10]><style>table.MsoNormalTable{mso-style-name:"Normale Tabelle";}</style><![endif]--><style id="x"><!-- .f{color:red} --></style></head>`, 1), ""},
		{"Word/supportLists", strings.Replace(word, `Hallo,`, `<![if !supportLists]><span style='mso-list:Ignore'>-<span style='font:7.0pt "Times New Roman"'>&nbsp;</span></span><![endif]>Punkt`, 1), ""},
		{"Word/vmlrendered image", strings.Replace(word, `Hallo,`, `<!--[if gte vml 1]><v:shape id="p" style='width:10pt'><v:imagedata src="cid:x" o:title=""/></v:shape><![endif]--><![if !vml]><img width=10 src="https://news.example/l.png"><![endif]>`, 1), ""},
		{"Word/Excel table", `<html><head><meta name=ProgId content=Excel.Sheet><style><!--table{mso-displayed-decimal-separator:"\,";} .xl65{mso-number-format:"\#\,\#\#0";}--></style></head><body><!--StartFragment-->` + imgRow + `<!--EndFragment--></body></html>`, ""},
		{"Word/Outlook rule wizard P tags", `<html><head><style type="text/css" style="display:none;"> P {margin-top:0;margin-bottom:0;} </style></head><body dir="ltr">` + imgRow + `<div id="appendonsend"></div><hr style="display:inline-block;width:98%" tabindex="-1"><div id="divRplyFwdMsg">x</div></body></html>`, ""},
		// <style> shapes.
		{"style/in head", page("News", `<style type="text/css">`+css+`</style>`, ""), ""},
		{"style/several in head", page("News", `<style>`+css+`</style><style media="screen">.x{color:red}</style>`, ""), ""},
		{"style/in body", page("News", "", `<style>`+css+`</style>`+imgRow), ""},
		{"style/comment wrapped", page("News", `<style type="text/css"><!-- `+css+` --></style>`, ""), ""},
		{"style/CDATA in CSS comments", page("News", `<style>/*<![CDATA[*/`+css+`/*]]>*/</style>`, ""), ""},
		{"style/CDATA bare", page("News", `<style><![CDATA[`+css+`]]></style>`, ""), ""},
		{"style/CSS comment with <", page("News", `<style>/* width < 600 */`+css+`</style>`, ""), ""},
		{"style/CSS comment with tag name", page("News", `<style>/* reset <table> spacing */`+css+`</style>`, ""), "css"},
		{"style/CSS comment with address in <>", page("News", `<style>/* Author: Jo <jo@news.example> */`+css+`</style>`, ""), "css"},
		{"style/data URL with <svg", page("News", `<style>`+css+`.i{background:url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg'><path d='M0 0'/></svg>")}</style>`, ""), "svg"},
		{"style/data URL with %3Csvg", page("News", `<style>`+css+`.i{background:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg'/%3E")}</style>`, ""), ""},
		{"style/web fonts and dark mode", page("News", `<style>@import url('https://fonts.example/css?family=Lato');@font-face{font-family:L;src:url(https://fonts.example/l.woff2) format("woff2")}@media (prefers-color-scheme:dark){.d{color:#fff!important}}:root{color-scheme:light dark}u + .body .g{display:block}</style>`, ""), ""},
		{"style/nested style", page("News", `<style><style>`+css+`</style></style>`, ""), "css"},
		{"style/unclosed before </head>", page("News", `<style>`+css, ""), "css"},
		{"style/<br> in style", page("News", `<style>body{margin:0}<br>.a{color:red}<br></style>`, ""), "css"},
		{"style/<p> in style", page("News", "", `<style><p>.a{color:red}</p></style>`+imgRow), "css"},
		{"style/in reply quote", page("News", "", `<blockquote type="cite"><style>`+css+`</style>`+imgRow+`</blockquote>`), ""},
		{"style/Gmail extension div", page("News", `<style>div[style*="margin: 16px 0;"]{margin:0!important}#MessageViewBody a{color:inherit}</style>`, ""), ""},
		// <title> shapes.
		{"title/plain", page("Weekly news &amp; offers", "", ""), ""},
		{"title/empty", page("", "", ""), ""},
		{"title/bare <", page("Save if x < 10 & more", "", ""), ""},
		{"title/<3", page("We <3 you", "", ""), ""},
		{"title/escaped tag", page("News &lt;b&gt;now&lt;/b&gt;", "", ""), ""},
		{"title/with <b>", page("News <b>now</b>", "", ""), "css"},
		{"title/with <br>", page("News<br>for you", "", ""), "css"},
		{"title/with address in <>", page("Message from Jo <jo@news.example>", "", ""), "css"},
		{"title/template <%= %>", page("<%= subject %>", "", ""), ""},
		{"title/template {{ }}", page("{{ subject }}", "", ""), ""},
		{"title/comment inside", page("<!-- subject -->", "", ""), ""},
		{"title/conditional comment beside", page("News</title><!--[if mso]><title>x</title><![endif]--><title>", "", ""), ""},
		{"title/no title", `<html><head><style>` + css + `</style></head><body>` + imgRow + `</body></html>`, ""},
		// <noscript> shapes.
		{"noscript/tracking pixel", page("News", "", `<noscript><img height="1" width="1" style="display:none" src="https://track.example/p.gif?ev=open"></noscript>`), ""},
		{"noscript/iframe", page("News", "", `<noscript><iframe src="https://track.example/ns.html" height="0" width="0" style="display:none;visibility:hidden"></iframe></noscript>`), ""},
		{"noscript/with style", page("News", `<noscript><style>.x{display:none}</style></noscript>`, ""), ""},
		{"noscript/with paragraph", page("News", "", `<noscript><p>Please view <a href="https://news.example/">online</a></p></noscript>`), ""},
		// <script> shapes.
		{"script/JSON-LD plain", page("News", `<script type="application/ld+json">{"@context":"http://schema.org","@type":"Order","merchant":{"@type":"Organization","name":"Shop"},"orderNumber":"1"}</script>`, ""), ""},
		{"script/JSON-LD promotion", page("News", `<script type="application/ld+json">[{"@context":"http://schema.org/","@type":"Organization","logo":"https://news.example/l.png"},{"@type":"DiscountOffer","description":"20% off & more"}]</script>`, ""), ""},
		{"script/JSON-LD with HTML", page("News", `<script type="application/ld+json">{"@context":"http://schema.org","@type":"JobPosting","description":"<p>We <b>hire</b></p>"}</script>`, ""), "css"},
		{"script/JSON-LD escaped HTML", page("News", `<script type="application/ld+json">{"@type":"JobPosting","description":"\u003cp\u003eWe hire\u003c/p\u003e"}</script>`, ""), ""},
		{"script/tracking snippet", page("News", `<script>(function(w,d){for(var i=0;i<3;i++){var s=d.createElement('script');s.src='https://track.example/t.js';d.head.appendChild(s)}})(window,document);</script>`, ""), ""},
		{"script/comment wrapped", page("News", "<script type=\"text/javascript\"><!--\nvar a=1;\n//--></script>", ""), ""},
		{"script/comment wrapped comparison", page("News", "<script><!--\nif (a < 2 && b < c[0]) { a = 1; }\n//--></script>", ""), ""},
		{"script/document.write comment wrapped", page("News", "", "<script><!--\ndocument.write('<img src=\"https://track.example/p.gif\">');\n//--></script>"), ""},
		{"script/document.write script comment wrapped", page("News", "", "<script><!--\ndocument.write('<script></script>');\n//--></script>"), ""},
		{"script/document.write html comment", page("News", "", `<script>document.write('<!-- banner -->')</script>`), ""},
		{"script/document.write js comment tag", page("News", "", `<script>/* banner */ document.write('<img src="https://track.example/p.gif">')</script>`), "css"},
		{"script/document.write tag", page("News", "", `<script>document.write('<img src="https://track.example/p.gif">')</script>`), "css"},
		{"script/external", page("News", `<script src="https://cdn.example/a.js"></script>`, ""), ""},
		// Other shapes.
		{"other/textarea plain", page("News", "", `<form action="https://news.example/f"><textarea name="t" rows="3">Your answer</textarea></form>`), ""},
		{"other/textarea with HTML", page("News", "", `<textarea><a href="https://news.example/">Embed code</a></textarea>`), "css"},
		{"other/select in form", page("News", "", `<form action="https://news.example/f"><select name="s"><option value="1">One</option><option>Two</option></select><input type="submit"></form>`), ""},
		{"other/iframe empty", page("News", "", `<iframe src="https://video.example/embed/1" width="560" height="315" frameborder="0" allowfullscreen></iframe>`), ""},
		{"other/iframe fallback text", page("News", "", `<iframe src="https://video.example/embed/1">Your client shows no frames.</iframe>`), ""},
		{"other/iframe fallback markup", page("News", "", `<iframe src="https://video.example/embed/1"><p>Your client shows no frames.</p></iframe>`), "css"},
		{"other/xmp and pre", page("News", "", `<pre>if (a &lt; b) {}</pre><xmp>if (a < b) {}</xmp>`), ""},
		{"other/xmp with tags", page("News", "", `<xmp><b>code</b></xmp>`), "css"},
		{"other/template", page("News", "", `<template><p>x</p></template>`), ""},
		{"other/frameset page", `<html><head><title>x</title></head><frameset cols="50%,50%"><frame src="https://news.example/a"><noframes><body>` + imgRow + `</body></noframes></frameset></html>`, "css"},
		{"other/noframes with text", page("News", "", `<noframes>No frames here</noframes>`), ""},
		{"other/text with <", page("News", "", `<p>1 < 2 and a<b, <- and </p>`), ""},
		{"other/inline SVG logo", page("News", "", `<svg width="10" height="10"><path d="M0 0"/></svg>`), "svg"},
		{"other/600 nested divs", page("News", "", strings.Repeat("<div>", 600)+imgRow+strings.Repeat("</div>", 600)), ""},
		{"other/300 nested reply tables", page("News", "", strings.Repeat("<table><tr><td>", 100)+imgRow+strings.Repeat("</td></tr></table>", 100)), ""},
		{"other/AMP boilerplate", page("News", `<style amp4email-boilerplate>body{visibility:hidden}</style><style amp-custom>.x{color:red}</style><script async src="https://cdn.example/v0.js"></script>`, ""), ""},
		{"other/Apple Mail reply", `<html><head><meta http-equiv="content-type" content="text/html; charset=utf-8"></head><body style="overflow-wrap: break-word; -webkit-nbsp-mode: space; line-break: after-white-space;">Hi<br><div><blockquote type="cite"><div>On 1 Jan 2026, Jo &lt;jo@news.example&gt; wrote:</div>` + page("News", `<style>`+css+`</style>`, "") + `</blockquote></div></body></html>`, ""},
		{"other/Gmail forward", `<div dir="ltr"><div class="gmail_quote"><div dir="ltr" class="gmail_attr">---------- Forwarded message ---------<br>From: <strong class="gmail_sendername" dir="auto">News</strong> <span dir="auto">&lt;<a href="mailto:n@news.example">n@news.example</a>&gt;</span><br></div><u></u><div style="margin:0"><style>` + css + `</style>` + imgRow + `</div></div></div>`, ""},
		{"other/bare fragment", imgRow, ""},
	}

	for _, s := range shapes {
		t.Run(s.name, func(t *testing.T) {
			served, _, err := servedMailHTML(s.html, nil, nil, testAppHosts)
			if err != nil {
				t.Fatal(err)
			}
			if got := remoteImagesRefusal(served); got != s.want {
				t.Errorf("remoteImagesRefusal = %q, want %q", got, s.want)
			}
		})
	}
}

func tagWithNAttrs(n int, closed bool) string {
	var b strings.Builder
	b.WriteString("<p")
	for i := range n {
		b.WriteString(" a")
		b.WriteString(strconv.Itoa(i))
		b.WriteString("=1")
	}
	if closed {
		b.WriteString(">x</p>")
	}
	return b.String()
}

func TestRemoteImagesAttrLimit(t *testing.T) {
	for _, c := range []struct {
		name   string
		n      int
		closed bool
		want   string
	}{
		{"1000 closed", 1000, true, ""},
		{"1001 closed", 1001, true, "css"},
		{"1000 unclosed at EOF", 1000, false, ""},
		{"1001 unclosed at EOF", 1001, false, "css"},
	} {
		t.Run(c.name, func(t *testing.T) {
			served, _, err := servedMailHTML(tagWithNAttrs(c.n, c.closed), nil, nil, testAppHosts)
			if err != nil {
				t.Fatal(err)
			}
			if got := remoteImagesRefusal(served); got != c.want {
				t.Errorf("remoteImagesRefusal = %q, want %q", got, c.want)
			}
		})
	}
}

func TestRemoteImagesDeepCSS(t *testing.T) {
	deep := strings.Repeat("<div>", 600)
	closeDeep := strings.Repeat("</div>", 600)
	if !cssCouldFetch(deep + `<p style="background:url(https://images.example/a)">x</p>` + closeDeep) {
		t.Error("deep style attribute not detected")
	}
	if !cssCouldFetch(`<p class="a" style="background:url(https://images.example/a)">x</p>`) {
		t.Error("second attribute style not detected")
	}
	if !cssCouldFetch(deep + `<style>.a{background:url(https://images.example/a)}</style>` + closeDeep) {
		t.Error("deep <style> element not detected")
	}
}

func checkRemoteImagesSuperset(t *testing.T, in string) {
	t.Helper()
	if foreignContent(in) != "" {
		return
	}
	s := cssFetchSurvivors(in)
	if len(s) > 0 && !strings.HasPrefix(s[0], "parse error:") && !cssCouldFetch(in) {
		t.Fatalf("cssFetchSurvivors found %v in %q, but cssCouldFetch allowed it", s, in)
	}
}

// FuzzRemoteImagesSuperset checks on unneutralized HTML (without inline SVG or
// MathML, which foreignContent refuses first) that everything the tree-based
// cssFetchSurvivors finds, cssCouldFetch refuses.
func FuzzRemoteImagesSuperset(f *testing.F) {
	for _, cases := range neutralizeCases {
		for _, c := range cases {
			f.Add(c.in)
		}
	}
	for _, c := range neutralizeCSSCases {
		f.Add(c.in)
	}
	for _, s := range []string{
		`<p style="background:url(http://x/a)">`,
		`<style>.a{background:url(http://x/a)}</style>`,
		`<noscript><p style="background:url(http://x/a)"></noscript>`,
		`<noscript><style>.a{background:url(http://x/a)}</style></noscript>`,
		`<frameset><title></frameset><p style="mask:url(http://x/a)">x</p></title>`,
		`<template><col><title></template><p style="mask:url(http://x/a)">x</p></title>`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		checkRemoteImagesSuperset(t, cleanLikeMIME(in))
	})
}

func TestRemoteImagesSupersetRandom(t *testing.T) {
	pieces := strings.Split("<|>|/|=|\"|'| |\n|-->|--!>|<!--|<!|</|<?x |<script>|</script>|<style>|<style/>|<STYLE x>|p{b:url(x)}|p{b:foo(x)}|</style>|<title>|</title>|<noscript>|</noscript>|<noscript/>|<head>|</head>|<textarea>|</textarea>|<plaintext>|<xmp>|</xmp>|<iframe>|</iframe>|<noembed>|</noembed>|<noframes>|</noframes>|<p style=\"|<b style='mask:url(x)'>|<html style=mask:url(x)>|<body style=a:url(x) style=b>|url(|)|&quot|&#x75;rl(|\\75rl(|<table>|<tr>|<td>|</td>|<select>|</select>|<option>|<optgroup>|<input>|</table>|<template>|</template>|<b>|</b>|<a>|</p>|<br/>|</br>|<body>|</body>|</html>|<caption>|<col>|<colgroup>|<frame>|<button>|<object>|<marquee>|<image>|<link>|<meta>|<base>|<nobr>|<h1>|<li>|<ruby><rt>|<form>|<isindex>|x", "|")
	r := rand.New(rand.NewPCG(177, 178))
	for range 100_000 {
		var b strings.Builder
		for range 2 + r.IntN(20) {
			b.WriteString(pieces[r.IntN(len(pieces))])
		}
		checkRemoteImagesSuperset(t, b.String())
	}
}

// TestTokenizerLockstep checks the three side-by-side agreement guards in
// tokenizerCouldFetch: token end, token kind and trailing bytes at EOF.
func TestTokenizerLockstep(t *testing.T) {
	// Same token kinds (start tag, text, end tag, start tag), different ends
	// for the first two: x/net/html takes <p style> for part of title="...",
	// while the standard and htmlScanner see an element.
	endsDoc := `<script><!----!><?<script></script><a title="</script><p style="mask-image:url(https://sender.example/m.png)" x="">`
	if !tokenizerCouldFetch(endsDoc) {
		t.Error("tokenizerCouldFetch allowed a document where token ends disagree")
	}
	if got := remoteImagesRefusal(endsDoc); got != "css" {
		t.Errorf("remoteImagesRefusal = %q, want \"css\"", got)
	}

	// Same token boundary (end == len(doc)) and no CSS in x/net/html's view,
	// but different token kinds (end tag / comment vs raw text).
	for _, doc := range []string{"</script>", "<!--a-->"} {
		if !tokenizerCouldFetchWith(doc, &htmlScanner{doc: doc, raw: "title"}) {
			t.Errorf("tokenizerCouldFetchWith(%q) allowed a token kind disagreement", doc)
		}
	}

	// Both report end-of-tokens (ErrorToken and htmlEnd) while s.end != len(doc).
	if !tokenizerCouldFetchWith("<a ", &htmlScanner{doc: ""}) {
		t.Error("tokenizerCouldFetchWith allowed s.end != len(doc) at ErrorToken")
	}
}
