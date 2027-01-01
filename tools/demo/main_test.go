package main

import (
	"net/mail"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
)

func TestMain(m *testing.M) {
	os.Exit(storetest.Main(m))
}

func TestParseNow(t *testing.T) {
	wall := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	clock := func() time.Time { return wall }

	got, err := parseNow("", clock)
	if err != nil || !got.Equal(wall) {
		t.Fatalf("empty: got %v, %v; want the wall clock %v", got, err, wall)
	}

	got, err = parseNow("2026-10-23T08:41:00Z", clock)
	want := time.Date(2026, 10, 23, 8, 41, 0, 0, time.UTC)
	if err != nil || !got.Equal(want) {
		t.Fatalf("RFC 3339: got %v, %v; want %v", got, err, want)
	}

	got, err = parseNow("2026-10-23T10:41:00+02:00", clock)
	if err != nil || !got.Equal(want) {
		t.Fatalf("RFC 3339 with offset: got %v, %v; want %v", got, err, want)
	}

	for _, bad := range []string{"2026-10-23", "yesterday", "2026-10-23 08:41:00"} {
		if _, err := parseNow(bad, clock); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}
}

// The server gives a mail with inline SVG or MathML no remote images (the
// bytes "<svg" or "<math", any case; foreignContent in internal/web). The
// mails whose remote images the e2e specs load (referrer.spec.ts,
// css-images.spec.ts' controls, reading.spec.ts' long mail) must not have
// them; the stereoscope mail must.
func TestRemoteImageMailsHaveNoSVG(t *testing.T) {
	d := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	foreign := func(raw string) bool {
		l := strings.ToLower(raw)
		return strings.Contains(l, "<svg") || strings.Contains(l, "<math")
	}
	mails := map[string]message{"periscope": hintCheck(d), "semaphore": referrerCheck(d), "zoetrope": cssCheck(d)}
	for i, m := range offsite(func(days, hours int) time.Time { return d }) {
		mails["offsite "+string(rune('0'+i))] = m
	}
	for name, m := range mails {
		if foreign(m.raw) {
			t.Errorf("%s has inline SVG or MathML: its remote images would be refused", name)
		}
	}
	if !foreign(cssSVGCheck(d).raw) {
		t.Error("stereoscope has no inline SVG or MathML")
	}
}

// The auditor's grant window is dated from -now alone, and the demo stops
// once the wall clock reaches its last hour instead of moving it
// (pklnx/archivum#20). now is scripts/docs-screenshots.sh's DOCS_NOW.
func TestAuditorWindow(t *testing.T) {
	now := time.Date(2026, 10, 23, 8, 41, 0, 0, time.UTC)
	wantStart := time.Date(2026, 10, 22, 8, 0, 0, 0, time.UTC)
	wantEnd := time.Date(2027, 1, 20, 8, 0, 0, 0, time.UTC)
	for _, wall := range []time.Time{
		now,
		time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
		time.Date(2027, 1, 20, 6, 59, 0, 0, time.UTC),
	} {
		start, end, err := auditorWindow(now, wall)
		if err != nil || !start.Equal(wantStart) || !end.Equal(wantEnd) {
			t.Errorf("wall %v: %v to %v, %v; want %v to %v", wall, start, end, err, wantStart, wantEnd)
		}
	}
	for _, wall := range []time.Time{
		time.Date(2027, 1, 20, 7, 0, 0, 0, time.UTC),
		time.Date(2027, 6, 1, 0, 0, 0, 0, time.UTC),
	} {
		if _, _, err := auditorWindow(now, wall); err == nil || !strings.Contains(err.Error(), "DOCS_NOW") {
			t.Errorf("wall %v: %v; want an error that names DOCS_NOW", wall, err)
		}
	}
	// Without -now the demo's now is the wall clock: always covered.
	wall := time.Date(2030, 3, 4, 5, 6, 7, 0, time.UTC)
	if _, _, err := auditorWindow(wall, wall); err != nil {
		t.Errorf("now = wall: %v", err)
	}
}

// Archive/2014 holds three messages for web/e2e/retention.spec.ts: on every
// day of the year (turn of the year and 29 February included) and in every
// time zone, all three stay in one calendar year, are due under a ten-year
// rule, and the hold's before:2014-06-01 keeps only the court mail even with
// PostgreSQL's ±1-day hold buffer (InsertDeletionCandidates / DeletableOf).
func TestArchive2014Dates(t *testing.T) {
	retentionLoc, err := time.LoadLocation(store.DefaultRetentionTimeZone)
	if err != nil {
		t.Fatalf("load %s: %v", store.DefaultRetentionTimeZone, err)
	}
	zones := []*time.Location{
		time.UTC,
		retentionLoc,
		time.FixedZone("UTC-10", -10*3600),
		time.FixedZone("UTC+14", 14*3600),
	}

	type sample struct {
		name string
		now  time.Time
	}
	var samples []sample
	// Turn-of-year instant around UTC/CET midnight across all four zones.
	turnOfYear := time.Date(2026, time.December, 31, 23, 30, 0, 0, time.UTC)
	samples = append(samples,
		sample{"2026-12-31 23:30 UTC", turnOfYear},
		sample{"2027-01-01 00:30 CET", turnOfYear.In(retentionLoc)},
	)
	for _, z := range zones {
		if z != time.UTC && z != retentionLoc {
			samples = append(samples, sample{"2026-12-31 23:30Z in " + z.String(), turnOfYear.In(z)})
		}
	}
	days := []struct {
		year  int
		month time.Month
		day   int
	}{
		{2027, time.January, 1},
		{2027, time.January, 15},
		{2027, time.January, 30},
		{2027, time.January, 31},
		{2027, time.February, 28},
		{2028, time.February, 29},
		{2027, time.March, 1},
		{2027, time.July, 15},
		{2027, time.December, 31},
	}
	for _, d := range days {
		for _, z := range zones {
			now := time.Date(d.year, d.month, d.day, 12, 0, 0, 0, z)
			samples = append(samples, sample{now.Format("2006-01-02 15:04") + " " + z.String(), now})
		}
	}

	for _, sc := range samples {
		var archive []datedMessage
		for _, m := range datedMessages(sc.now) {
			if m.account == "personal" && m.mailbox == "Archive/2014" {
				archive = append(archive, m)
			}
		}
		if len(archive) != 3 {
			t.Errorf("%s: got %d Archive/2014 messages, want 3", sc.name, len(archive))
			continue
		}

		type parsed struct {
			subject string
			court   bool
			at      time.Time
			sentAt  time.Time
		}
		msgs := make([]parsed, 0, len(archive))
		courtCount := 0
		for _, m := range archive {
			rm, err := mail.ReadMessage(strings.NewReader(m.raw))
			if err != nil {
				t.Errorf("%s: parse message: %v", sc.name, err)
				continue
			}
			sentAt, err := rm.Header.Date()
			if err != nil {
				t.Errorf("%s: parse Date header: %v", sc.name, err)
				continue
			}
			if !sentAt.Equal(m.at.Truncate(time.Second)) {
				t.Errorf("%s: %q: Date header %v != internal date %v", sc.name, rm.Header.Get("Subject"), sentAt, m.at)
			}
			isCourt := strings.Contains(rm.Header.Get("From"), "registry@court.example")
			if isCourt {
				courtCount++
			}
			msgs = append(msgs, parsed{
				subject: rm.Header.Get("Subject"),
				court:   isCourt,
				at:      m.at,
				sentAt:  sentAt,
			})
		}
		if courtCount != 1 {
			t.Errorf("%s: got %d court messages, want 1", sc.name, courtCount)
		}

		// Check 1: all three messages (internal date and Date header) share
		// one calendar year in DefaultRetentionTimeZone, UTC and now.Location().
		checkLocs := []*time.Location{retentionLoc, time.UTC}
		if sc.now.Location() != retentionLoc && sc.now.Location() != time.UTC {
			checkLocs = append(checkLocs, sc.now.Location())
		}
		for _, loc := range checkLocs {
			years := map[int]bool{}
			for _, m := range msgs {
				years[m.at.In(loc).Year()] = true
				years[m.sentAt.In(loc).Year()] = true
			}
			if len(years) != 1 {
				t.Errorf("%s: one-year check (%s): messages span %d years %v", sc.name, loc, len(years), years)
			}
		}

		// Check 2: all three messages are due under a ten-year rule in
		// DefaultRetentionTimeZone (end of basis calendar year + 10 years <= now).
		for _, m := range msgs {
			basis := m.at
			if m.sentAt.After(basis) {
				basis = m.sentAt
			}
			retainUntil := time.Date(basis.In(retentionLoc).Year()+11, time.January, 1, 0, 0, 0, 0, retentionLoc)
			if retainUntil.After(sc.now) {
				t.Errorf("%s: 10-year due check: %q retains until %v, after %v", sc.name, m.subject, retainUntil, sc.now)
			}
		}

		// Check 3: hold before:2014-06-01 (local midnight in UTC-12..UTC+14
		// with PostgreSQL's ±1-day buffer) holds only the court mail.
		for _, m := range msgs {
			earliest, latest := m.at, m.sentAt
			if latest.Before(earliest) {
				earliest, latest = latest, earliest
			}
			for offset := -12; offset <= 14; offset++ {
				loc := time.FixedZone("", offset*3600)
				periodEnd := time.Date(2014, time.June, 1, 0, 0, 0, 0, loc)
				bufferedHeld := earliest.Add(-24 * time.Hour).Before(periodEnd)
				if m.court {
					if !latest.Before(periodEnd) || !bufferedHeld {
						t.Errorf("%s: hold before:2014-06-01 check (UTC%+d): court mail %q (%v) is not held", sc.name, offset, m.subject, latest)
						break
					}
				} else {
					if bufferedHeld {
						t.Errorf("%s: hold before:2014-06-01 check (UTC%+d): non-court mail %q (%v) is held within ±1-day buffer", sc.name, offset, m.subject, earliest)
						break
					}
				}
			}
		}
	}
}
