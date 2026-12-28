package store

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/store/db"
)

// Lists of messages and of conversations and legal holds, with a text (free
// text, sender, recipient, attachment name), with the filter "only in the
// archive" (gone) or without either (docs/development/architecture.md,
// "Search").
//
// The word indexes hold keys that begin with a message store (00065), so a
// search reads only the keys of its reader's stores. Of an account the
// reader may open only in part, the store holds more than they may open;
// there the search goes through the messages they may open instead, up to
// maxAddressMatches of them.

// maxCandidates is how many candidates one page statement gets at most.
const maxCandidates = 5000

func hasText(p db.SearchMessagesPageParams) bool {
	return p.Query != nil || p.FromPattern != nil || p.ToPattern != nil || p.AttachmentPattern != nil
}

// textRows is a page of textPage.
type textRows struct {
	rows []listRow
	// counts are the matches per thread, for pages of threads.
	counts map[string]int64
	// attachments are the attachments of the rows that matched the query
	// by an attachment only.
	attachments []db.AttachmentSnippetsRow
	// preview is the query of the snippets (previewQuery); nil without a
	// search text and for a hold, which has none.
	preview *string
}

// listRow is a row of any of the list statements; thread is empty in a
// list of messages.
type listRow struct {
	db.SearchMessagesPageRow
	thread string
}

// candidate is a row that can match, in the order of the lists: newest
// first, then by hash and store. The store is part of the order because
// copies of a message can have one date, and only one of them is listed.
type candidate struct {
	sha   string
	at    time.Time
	store int64
}

func (a candidate) compare(b candidate) int {
	if c := b.at.Compare(a.at); c != 0 {
		return c
	}
	if c := strings.Compare(b.sha, a.sha); c != 0 {
		return c
	}
	switch {
	case a.store > b.store:
		return -1
	case a.store < b.store:
		return 1
	}
	return 0
}

// snapshot runs fn in a read-only transaction in which every statement
// sees the same state, with the plan settings of a search (LocalSearch).
// fn uses only q (see hashLookup).
func (s *Store) snapshot(ctx context.Context, fn func(q *db.Queries) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.q.WithTx(tx)
	if err := q.LocalSearch(ctx); err != nil {
		return err
	}
	return fn(q)
}

// textPage returns the first p.RowLimit messages after p's cursor, or with
// threads the conversations, that match p in the scope. All its statements
// see one snapshot: otherwise a row that moves to another store between
// the candidates and the page would match in neither, and a legal hold
// would miss the message.
func (s *Store) textPage(ctx context.Context, sc Scope, p db.SearchMessagesPageParams, threads bool) (textRows, error) {
	var out textRows
	if len(sc.Accounts) == 0 {
		return out, nil
	}
	err := s.snapshot(ctx, func(q *db.Queries) error {
		t := &textSearcher{q: q, p: p, sc: sc, threads: threads}
		if err := t.prepare(ctx); err != nil {
			return err
		}
		if t.listed() {
			if err := q.LocalList(ctx); err != nil {
				return err
			}
		}
		var err error
		out, err = t.run(ctx)
		return err
	})
	return out, err
}

// searchSnapshotHook, set by tests, runs after each read of candidates.
var searchSnapshotHook func()

// textSearcher is one textPage.
type textSearcher struct {
	q       *db.Queries
	p       db.SearchMessagesPageParams
	sc      Scope
	threads bool
	// prefixes and rowStores are those of the whole scope (SearchStores).
	prefixes, rowStores []int64
	// indexed are the accounts whose candidates come from the indexes,
	// visible the rows that can match in the others.
	indexed []int64
	visible []candidate
	keys    keyQueries
	// newest are the prefixes of the indexed accounts in a list without a
	// text and without gone, whose candidates are their newest messages.
	newest []int64
	// accounts are those of the scope that the search reads: in such a list
	// of one folder, those where the reader may open a folder of its name.
	accounts []ScopeAccount
	// named are these folders. folders, after byFolder, are those whose
	// messages ScopeNewest still looks for.
	named   []db.FoldersByNameRow
	folders []int64
	// dated are the indexed accounts, in a list without a text, of which the
	// reader may open only chosen folders within a period (see byPeriod).
	dated []int64
	// seen counts the messages the reader may open among visible.
	seen int
	text *db.SearchTextRow // see searchText
}

// searchText returns the filters as PostgreSQL parses them, read once.
func (t *textSearcher) searchText(ctx context.Context) (db.SearchTextRow, error) {
	if t.text == nil {
		r, err := t.q.SearchText(ctx, db.SearchTextParams{
			Query: deref(t.p.Query), FromAddr: likeValue(t.p.FromPattern), ToAddr: likeValue(t.p.ToPattern), Attachment: likeValue(t.p.AttachmentPattern),
		})
		if err != nil {
			return r, err
		}
		t.text = &r
	}
	return *t.text, nil
}

// prepare decides per account where its candidates come from and builds
// the queries over the keys.
func (t *textSearcher) prepare(ctx context.Context) error {
	accounts := t.p.Accounts
	rowAccounts := accounts
	if t.p.ToPattern != nil {
		rowAccounts = append(slices.Clone(accounts), t.p.EnvelopeAccounts...)
	}
	stores, err := t.q.SearchStores(ctx, db.SearchStoresParams{Accounts: accounts, RowAccounts: rowAccounts})
	if err != nil {
		return err
	}
	t.prefixes, t.rowStores, t.accounts = stores.Prefixes, stores.RowStores, t.sc.Accounts
	if t.listed() && t.p.Folder != nil {
		if err := t.nameFolders(ctx); err != nil {
			return err
		}
	}
	if err := t.readInPart(ctx); err != nil {
		return err
	}
	if t.p.Gone && !hasText(t.p) || len(t.indexed) == 0 && (!hasText(t.p) || len(t.p.EnvelopeAccounts) == 0) {
		return nil
	}
	index := t.prefixes
	if len(t.indexed) < len(accounts) {
		if index, err = t.prefixesOf(ctx, t.indexed); err != nil {
			return err
		}
	}
	if !hasText(t.p) {
		t.newest = index
		return nil
	}
	lowered, err := t.searchText(ctx)
	if err != nil {
		return err
	}
	t.keys, err = buildKeyQueries(t.p, lowered, index)
	return err
}

// listed reports whether the search has neither a text nor gone.
func (t *textSearcher) listed() bool { return !hasText(t.p) && !t.p.Gone }

// period reports whether the scope has a period.
func (t *textSearcher) period() bool {
	from, until := t.sc.Period()
	return from != nil || until != nil
}

// nameFolders finds the folders that the filter names and the reader may
// open, and leaves out the accounts without one.
func (t *textSearcher) nameFolders(ctx context.Context) error {
	rows, err := t.q.FoldersByName(ctx, db.FoldersByNameParams{Accounts: t.p.Accounts, Name: *t.p.Folder})
	if err != nil {
		return err
	}
	t.accounts = nil
	for _, a := range t.sc.Accounts {
		n := len(t.named)
		for _, r := range rows {
			if r.AccountID == a.ID && (a.ByAddress() || a.Folders == nil || slices.Contains(a.Folders, r.ID)) {
				t.named = append(t.named, r)
			}
		}
		if len(t.named) > n {
			t.accounts = append(t.accounts, a)
		}
	}
	return nil
}

// byFolder goes on with a list of one folder whose messages are not among
// the newest of their accounts: walking on by date could read the whole
// mailbox. The smallest of the folders, up to maxAddressMatches messages in
// all, give their messages; for the others ScopeNewest looks for the
// messages in them. With a period on the scope all are such others (see
// TestListFolder); so are the accounts read by address, and all in a search
// in one conversation, which is short.
func (t *textSearcher) byFolder(ctx context.Context) error {
	accountOf, small, left := map[int64]int64{}, []int64{}, []int64{}
	for _, f := range t.named {
		i := slices.IndexFunc(t.accounts, func(a ScopeAccount) bool { return a.ID == f.AccountID })
		switch {
		case !slices.Contains(t.indexed, f.AccountID):
			continue
		case t.period() || t.p.Thread != nil || t.accounts[i].ByAddress():
			left = append(left, f.ID)
		default:
			small = append(small, f.ID)
		}
		accountOf[f.ID] = f.AccountID
	}
	if len(small) > 0 {
		sizes, err := t.q.FolderSizes(ctx, db.FolderSizesParams{Folders: small, RowLimit: int32(maxAddressMatches) + 1}) //nolint:gosec // small
		if err != nil {
			return err
		}
		small = small[:0]
		sum := int64(0)
		for _, s := range sizes {
			if sum += s.Size; sum <= int64(maxAddressMatches) {
				small = append(small, s.ID)
			} else {
				left = append(left, s.ID)
			}
		}
	}
	if len(small) > 0 {
		rows, err := t.q.FolderMessages(ctx, db.FolderMessagesParams{Folders: small, After: t.p.After, Before: t.p.Before})
		if err != nil {
			return err
		}
		for _, r := range rows {
			t.visible = append(t.visible, candidate{sha: r.Sha256, at: r.SortAt, store: r.StoreID})
		}
		t.sortVisible()
	}
	t.folders = left
	accounts := make([]int64, len(left))
	for i, f := range left {
		accounts[i] = accountOf[f]
	}
	var err error
	t.newest, err = t.prefixesOf(ctx, accounts)
	return err
}

func (t *textSearcher) sortVisible() {
	slices.SortFunc(t.visible, candidate.compare)
	t.visible = slices.CompactFunc(t.visible, func(a, b candidate) bool { return a.compare(b) == 0 })
}

func (t *textSearcher) prefixesOf(ctx context.Context, accounts []int64) ([]int64, error) {
	if len(accounts) == 0 {
		return []int64{}, nil
	}
	r, err := t.q.SearchStores(ctx, db.SearchStoresParams{Accounts: accounts, RowAccounts: []int64{}})
	return r.Prefixes, err
}

// readInPart collects the messages the reader may open in the accounts
// they read only in part: by address, by chosen folders, or, with a
// period on the scope, any account. Without a text and without gone, an
// account that only the period limits counts as read in full: its newest
// messages are read by date within the period (After, Before), so none
// outside it (see TestListPeriod). One that chosen folders and a period
// limit is read by date at first too (byPeriod), as VisibleByPeriod reads
// all its messages in the period; a list with "has attachment" or of one
// conversation collects it here instead (see TestLimitedReaders,
// TestLimitedConversation).
//
// With more than maxAddressMatches in all these accounts together, they go
// through the indexes like the others; the result is the same but for what
// VisibleByAddress says of copies with different dates. Only messages the
// reader may open count, and in a list of one folder only those of that
// folder where the reader may open chosen folders.
func (t *textSearcher) readInPart(ctx context.Context) error {
	period, listed := t.period(), t.listed()
	t.indexed = []int64{}
	all, address := make([]int64, len(t.accounts)), false
	// part: the accounts read in part other than by address; whole: those
	// of them that only the period limits.
	part, whole := []int64{}, []int64{}
	for i, a := range t.accounts {
		all[i] = a.ID
		switch {
		case a.ByAddress():
			address = true
		case period && a.Folders != nil && listed && !t.p.HasAttachment && t.p.Thread == nil:
			t.dated, t.indexed = append(t.dated, a.ID), append(t.indexed, a.ID)
		case period && a.Folders == nil && !listed:
			part, whole = append(part, a.ID), append(whole, a.ID)
		case a.Folders != nil:
			part = append(part, a.ID)
		default:
			t.indexed = append(t.indexed, a.ID)
		}
	}
	if len(t.indexed) == len(t.accounts) {
		return nil
	}
	p := t.p
	if address {
		rows, err := t.q.VisibleByAddress(ctx, db.VisibleByAddressParams{
			AllKeys: slices.Compact(slices.Sorted(slices.Values(p.ScopeAddressKeys))), ScopeAddressAccounts: p.ScopeAddressAccounts,
			ScopeAddressKeys: p.ScopeAddressKeys, ScopeAddressFrom: p.ScopeAddressFrom, ScopeAddressUntil: p.ScopeAddressUntil,
			After: p.After, Before: p.Before, RowLimit: visibleLimit(), RowStores: t.rowStores,
		})
		if err != nil {
			return err
		}
		for _, r := range rows {
			t.see(r.Sha256, r.SortAt, r.StoreID, r.Seen)
		}
	}
	switch {
	case len(part) == 0 || t.seen > maxAddressMatches:
	case period:
		if err := t.collectPeriod(ctx, part, whole); err != nil {
			return err
		}
	default:
		folderAccounts, folders := t.foldersIn(part)
		rows, err := t.q.VisibleByFolder(ctx, db.VisibleByFolderParams{
			ScopeFolderAccounts: folderAccounts, ScopeFolders: folders,
			After: p.After, Before: p.Before, RowLimit: visibleLimit(), RowStores: t.rowStores,
		})
		if err != nil {
			return err
		}
		for _, r := range rows {
			t.see(r.Sha256, r.SortAt, r.StoreID, r.Seen)
		}
	}
	narrowed := t.seen <= maxAddressMatches
	if !narrowed {
		t.visible, t.indexed, t.dated = nil, all, nil
	}
	if addressPathHook != nil {
		addressPathHook(narrowed)
	}
	t.sortVisible()
	return nil
}

// visibleLimit is how many rows a Visible... statement reads at most: one
// more than count.
func visibleLimit() int32 { return int32(maxAddressMatches) + 1 } //nolint:gosec // small

// see adds a row of a Visible... statement; own rows count.
func (t *textSearcher) see(sha string, at time.Time, store int64, own bool) {
	t.visible = append(t.visible, candidate{sha: sha, at: at, store: store})
	if own {
		t.seen++
	}
}

// foldersIn returns the chosen folders of the scope with their accounts; in
// a list of one folder those of its name in accounts.
func (t *textSearcher) foldersIn(accounts []int64) (folderAccounts, folders []int64) {
	if t.named == nil {
		return t.p.ScopeFolderAccounts, t.p.ScopeFolders
	}
	folderAccounts, folders = []int64{}, []int64{}
	for _, f := range t.named {
		if slices.Contains(accounts, f.AccountID) {
			folderAccounts, folders = append(folderAccounts, f.AccountID), append(folders, f.ID)
		}
	}
	return folderAccounts, folders
}

// collectPeriod collects the messages the reader may open in accounts
// within the period; whole are those of them granted with all folders.
func (t *textSearcher) collectPeriod(ctx context.Context, accounts, whole []int64) error {
	prefixes, err := t.prefixesOf(ctx, accounts)
	if err != nil {
		return err
	}
	folderAccounts, folders := t.foldersIn(accounts)
	rows, err := t.q.VisibleByPeriod(ctx, db.VisibleByPeriodParams{
		Prefixes: prefixes, WholeAccounts: whole, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders,
		After: t.p.After, Before: t.p.Before, RowLimit: visibleLimit(), RowStores: t.rowStores,
	})
	if err != nil {
		return err
	}
	for _, r := range rows {
		t.see(r.Sha256, r.SortAt, r.StoreID, r.Seen)
	}
	return nil
}

// byPeriod goes on with a list whose page the newest messages of the dated
// accounts did not fill: most of what lies there is not for the reader, or
// what they may open is old. It collects the messages they may open there,
// once, and the walk by date goes on in the other accounts only. With more
// than maxAddressMatches in all, it goes on in the dated ones too. What
// readInPart has collected stays: VisibleByAddress must not run after
// LocalList.
func (t *textSearcher) byPeriod(ctx context.Context) error {
	dated, before := t.dated, slices.Clone(t.visible)
	t.dated = nil
	if err := t.collectPeriod(ctx, dated, []int64{}); err != nil {
		return err
	}
	narrowed := t.seen <= maxAddressMatches
	if addressPathHook != nil {
		addressPathHook(narrowed)
	}
	if !narrowed {
		t.visible = before
		return nil
	}
	t.sortVisible()
	t.indexed = slices.DeleteFunc(t.indexed, func(id int64) bool { return slices.Contains(dated, id) })
	var err error
	t.newest, err = t.prefixesOf(ctx, t.indexed)
	return err
}

// run reads candidates and the rows among them that match until the page
// is full.
func (t *textSearcher) run(ctx context.Context) (textRows, error) {
	var out textRows
	want := int(t.p.RowLimit)
	// A row can come from each query of its store.
	first := min((want+want/4+2)*max(1, t.keys.perPrefix), maxCandidates)
	n := first
	// The caller's cursor names a listed message: store 0 is before every
	// copy of it.
	var after *candidate
	if t.p.CursorAt != nil && t.p.CursorSha != nil {
		after = &candidate{sha: strings.TrimRight(*t.p.CursorSha, " "), at: *t.p.CursorAt}
	}
	for round := 1; ; round++ {
		if round == 3 && len(t.dated) > 0 {
			if err := t.byPeriod(ctx); err != nil {
				return out, err
			}
			// The page statement checks every candidate it gets, and what
			// is collected is for the reader: few fill the page.
			n = first
		}
		if round == 3 && len(t.newest) > 0 && t.named != nil {
			if err := t.byFolder(ctx); err != nil {
				return out, err
			}
			if len(t.newest) == 0 {
				n = first // likewise, all lie in the folder
			}
		}
		cs, err := t.candidates(ctx, after, n)
		if err != nil {
			return out, err
		}
		if searchSnapshotHook != nil {
			searchSnapshotHook()
		}
		if len(cs) == 0 {
			break
		}
		// A message found by its text and by an attachment comes twice.
		shas, stores := make([]string, 0, len(cs)), make([]int64, 0, len(cs))
		for i, c := range cs {
			if i == 0 || c.compare(cs[i-1]) != 0 {
				shas, stores = append(shas, c.sha), append(stores, c.store)
			}
		}
		rows, err := t.page(ctx, shas, stores, want-len(out.rows))
		if err != nil {
			return out, err
		}
		out.rows = append(out.rows, rows...)
		if len(out.rows) >= want || len(cs) < n {
			break
		}
		after = &cs[len(cs)-1]
		n = min(n*4, maxCandidates)
	}
	return out, t.finish(ctx, &out)
}

// candidates returns the next n candidates after the cursor, of the
// indexed accounts and of the others in one order; fewer when there are no
// more.
func (t *textSearcher) candidates(ctx context.Context, after *candidate, n int) ([]candidate, error) {
	p, limit := t.p, int32(n) //nolint:gosec // maxCandidates
	var at *time.Time
	var sha *string
	var store int64
	if after != nil {
		at, sha, store = &after.at, &after.sha, after.store
		k, _ := slices.BinarySearchFunc(t.visible, *after, candidate.compare)
		for k < len(t.visible) && t.visible[k].compare(*after) == 0 {
			k++
		}
		t.visible = t.visible[k:]
	}
	var cs []candidate
	switch {
	case t.keys.any():
		rows, err := t.q.TextCandidates(ctx, db.TextCandidatesParams{
			MessageQueries: t.keys.messages, AttachmentQueries: t.keys.attachments, EnvelopeQueries: t.keys.envelopes, RowStores: t.rowStores,
			HasAttachment: p.HasAttachment, Thread: p.Thread, After: p.After, Before: p.Before,
			CursorAt: at, CursorSha: sha, CursorStore: store, RowLimit: limit,
		})
		if err != nil {
			return nil, fmt.Errorf("search candidates: %w", err)
		}
		for _, r := range rows {
			cs = append(cs, candidate{sha: r.Sha256, at: r.SortAt, store: r.StoreID})
		}
	case len(t.newest) > 0:
		rows, err := t.q.ScopeNewest(ctx, db.ScopeNewestParams{
			Prefixes: t.newest, Folders: t.folders, HasAttachment: p.HasAttachment, Thread: p.Thread, After: p.After, Before: p.Before,
			CursorAt: at, CursorSha: sha, CursorStore: store, RowLimit: limit,
		})
		if err != nil {
			return nil, fmt.Errorf("list candidates: %w", err)
		}
		for _, r := range rows {
			cs = append(cs, candidate{sha: r.Sha256, at: r.SortAt, store: r.StoreID})
		}
	case p.Gone && !hasText(p) && len(t.indexed) > 0:
		rows, err := t.q.GoneCandidates(ctx, db.GoneCandidatesParams{
			Accounts: t.indexed, RowStores: t.rowStores, After: p.After, Before: p.Before,
			CursorAt: at, CursorSha: sha, CursorStore: store, RowLimit: limit,
		})
		if err != nil {
			return nil, fmt.Errorf("search candidates: %w", err)
		}
		for _, r := range rows {
			cs = append(cs, candidate{sha: r.Sha256, at: r.SortAt, store: r.StoreID})
		}
	}
	cs = append(cs, t.visible[:min(n, len(t.visible))]...)
	slices.SortFunc(cs, candidate.compare)
	return cs[:min(n, len(cs))], nil
}

// page runs the page statement on the candidates.
func (t *textSearcher) page(ctx context.Context, shas []string, stores []int64, limit int) ([]listRow, error) {
	p := t.p
	p.Shas, p.Stores, p.RowStores, p.RowLimit = shas, stores, t.rowStores, int32(limit) //nolint:gosec // at most p.RowLimit
	if !t.threads {
		rows, err := t.q.SearchMessagesPage(ctx, p)
		out := make([]listRow, len(rows))
		for i, r := range rows {
			out[i] = listRow{SearchMessagesPageRow: r}
		}
		return out, err
	}
	rows, err := t.q.SearchThreadsPage(ctx, db.SearchThreadsPageParams{
		Shas: shas, Stores: stores, Prefixes: t.prefixes, RowStores: t.rowStores, Accounts: p.Accounts, Folder: p.Folder, NoSummary: p.NoSummary,
		ScopeAllFolderAccounts: p.ScopeAllFolderAccounts, ScopeFolderAccounts: p.ScopeFolderAccounts, ScopeFolders: p.ScopeFolders,
		ScopeAddressAccounts: p.ScopeAddressAccounts, ScopeAddressKeys: p.ScopeAddressKeys, ScopeAddressFrom: p.ScopeAddressFrom, ScopeAddressUntil: p.ScopeAddressUntil,
		Query: p.Query, Pattern: p.Pattern, FromPattern: p.FromPattern, ToPattern: p.ToPattern, AttachmentPattern: p.AttachmentPattern,
		QueryTokens: p.QueryTokens, QueryKeyTokens: p.QueryKeyTokens, TokenKeys: p.TokenKeys, PatternTokens: p.PatternTokens,
		FromTokens: p.FromTokens, ToTokens: p.ToTokens, EnvelopeTokens: p.EnvelopeTokens, AttachmentTokens: p.AttachmentTokens,
		EnvelopeAccounts: p.EnvelopeAccounts, HasAttachment: p.HasAttachment, Thread: p.Thread, After: p.After, Before: p.Before, Gone: p.Gone,
		CursorAt: p.CursorAt, CursorSha: p.CursorSha, RowLimit: p.RowLimit,
	})
	out := make([]listRow, len(rows))
	for i, r := range rows {
		out[i] = threadRow(r)
	}
	return out, err
}

// finish adds the counts of a page of threads, the attachments of the rows
// that matched by one, and the snippets of the others. The snippets are made
// here and not by the page statement: run repeats that one, and the time for
// them is limited per statement (previewBudget).
func (t *textSearcher) finish(ctx context.Context, out *textRows) error {
	p := t.p
	if len(out.rows) == 0 {
		return nil
	}
	if t.threads {
		counts, err := t.q.CountThreadPageMatches(ctx, db.CountThreadPageMatchesParams{
			ThreadKeys: threadKeys(out.rows), Prefixes: t.prefixes, RowStores: t.rowStores, Accounts: p.Accounts, Folder: p.Folder,
			ScopeAllFolderAccounts: p.ScopeAllFolderAccounts, ScopeFolderAccounts: p.ScopeFolderAccounts, ScopeFolders: p.ScopeFolders,
			ScopeAddressAccounts: p.ScopeAddressAccounts, ScopeAddressKeys: p.ScopeAddressKeys, ScopeAddressFrom: p.ScopeAddressFrom, ScopeAddressUntil: p.ScopeAddressUntil,
			Query: p.Query, Pattern: p.Pattern, FromPattern: p.FromPattern, ToPattern: p.ToPattern, AttachmentPattern: p.AttachmentPattern,
			QueryTokens: p.QueryTokens, QueryKeyTokens: p.QueryKeyTokens, TokenKeys: p.TokenKeys, PatternTokens: p.PatternTokens,
			FromTokens: p.FromTokens, ToTokens: p.ToTokens, EnvelopeTokens: p.EnvelopeTokens, AttachmentTokens: p.AttachmentTokens,
			EnvelopeAccounts: p.EnvelopeAccounts, HasAttachment: p.HasAttachment, Thread: p.Thread, After: p.After, Before: p.Before,
			// Not Gone: the count of a conversation has always been that of
			// its messages with the other filters.
		})
		if err != nil {
			return err
		}
		out.counts = make(map[string]int64, len(counts))
		for _, c := range counts {
			out.counts[c.ThreadKey] = c.Matches
		}
	}
	if p.Query == nil || p.NoSummary {
		return nil
	}
	text, err := t.searchText(ctx)
	if err != nil {
		return err
	}
	preview, err := previewQuery(text.Simple, text.German, text.English)
	if err != nil {
		return fmt.Errorf("preview query: %w", err)
	}
	out.preview = &preview
	var shas []string
	for _, r := range out.rows {
		if !r.TextMatch {
			shas = append(shas, r.Sha256)
		}
	}
	if len(shas) > 0 {
		if out.attachments, err = attachmentSnippets(ctx, t.q, p, preview, t.rowStores, shas); err != nil {
			return err
		}
	}
	return t.textSnippets(ctx, out)
}

// textSnippets sets the snippets of the plaintext rows that did not match by
// an attachment. The sealed ones get theirs in summaries.
func (t *textSearcher) textSnippets(ctx context.Context, out *textRows) error {
	type key struct {
		sha   string
		store int64
	}
	byAttachment := map[string]bool{}
	for _, a := range out.attachments {
		byAttachment[strings.TrimRight(a.Sha256, " ")] = true
	}
	index := map[key]int{}
	var shas []string
	var stores []int64
	for i, r := range out.rows {
		sha := strings.TrimRight(r.Sha256, " ")
		if r.CryptVersion > 0 || byAttachment[sha] {
			continue
		}
		index[key{sha, r.StoreID}] = i
		shas, stores = append(shas, r.Sha256), append(stores, r.StoreID)
	}
	if len(shas) == 0 {
		return nil
	}
	rows, err := t.q.TextSnippets(ctx, db.TextSnippetsParams{
		Shas: shas, Stores: stores, Preview: *out.preview, BudgetMs: previewBudget.Milliseconds(),
	})
	if err != nil {
		return fmt.Errorf("snippets: %w", err)
	}
	for _, r := range rows {
		if i, ok := index[key{strings.TrimRight(r.Sha256, " "), r.StoreID}]; ok {
			out.rows[i].Snippet = r.Snippet
		}
	}
	return nil
}

// attachmentSnippets returns the matching attachment of each message of
// shas, all of which matched p's query by an attachment only, with the
// snippets of the query preview.
func attachmentSnippets(ctx context.Context, q *db.Queries, p db.SearchMessagesPageParams, preview string, rowStores []int64, shas []string) ([]db.AttachmentSnippetsRow, error) {
	rows, err := q.AttachmentSnippets(ctx, db.AttachmentSnippetsParams{
		Query: *p.Query, Preview: preview, BudgetMs: previewBudget.Milliseconds(), Shas: shas, Accounts: p.Accounts, RowStores: rowStores,
		ScopeAllFolderAccounts: p.ScopeAllFolderAccounts, ScopeFolderAccounts: p.ScopeFolderAccounts, ScopeFolders: p.ScopeFolders, ScopeAfter: p.After, ScopeBefore: p.Before,
		ScopeAddressAccounts: p.ScopeAddressAccounts, ScopeAddressKeys: p.ScopeAddressKeys, ScopeAddressFrom: p.ScopeAddressFrom, ScopeAddressUntil: p.ScopeAddressUntil,
		QueryTokens: p.QueryTokens, QueryKeyTokens: p.QueryKeyTokens, TokenKeys: p.TokenKeys,
	})
	if err != nil {
		return nil, fmt.Errorf("attachment snippets: %w", err)
	}
	return rows, nil
}

// keyQueries are the tsqueries over the search keys: for messages and
// attachment texts at least one per prefix, for envelopes one per account.
type keyQueries struct {
	messages, attachments, envelopes []string
	// perPrefix is how many of messages each prefix has.
	perPrefix int
}

func (k keyQueries) any() bool {
	return len(k.messages)+len(k.attachments)+len(k.envelopes) > 0
}

// maxQueryLexeme is the longest lexeme a query asks for, in bytes: with
// the prefix a longer one can exceed what a tsquery holds. Its place in
// the query is then true.
const maxQueryLexeme = 2000

// PostgreSQL compares every key of a query with all others, so a query
// over the keys has a limited size, whatever the length of the filter:
//   - Of words that must all be there, the first maxArmKeys are asked for,
//     and of a value the first maxArmKeys runs. The others are left to the
//     page statement.
//   - Alternatives cannot be left out. With more than maxQueryKeys keys
//     together they are asked for in several queries.
const (
	maxArmKeys   = 64
	maxQueryKeys = 500 // measured: larger ones take longer than several
)

// withoutLongLexemes replaces the lexemes over maxQueryLexeme by true.
func withoutLongLexemes(n *tsNode) *tsNode {
	switch {
	case n == nil:
		return nil
	case n.op == tsLexeme && len(n.lex) > maxQueryLexeme:
		return &tsNode{op: tsTrue}
	case n.op == tsLexeme || n.op == tsTrue:
		return n
	}
	return &tsNode{op: n.op, a: withoutLongLexemes(n.a), b: withoutLongLexemes(n.b)}
}

// firstLexemes keeps of every alternative of n the first maxArmKeys lexemes
// that must all match, those without a negation first, as a negation
// excludes little.
func firstLexemes(n *tsNode) *tsNode {
	alternatives, cut := n.branches(tsOr), false
	for i, alt := range alternatives {
		if alt.lexemes() <= maxArmKeys {
			continue
		}
		all := alt.branches(tsAnd)
		slices.SortStableFunc(all, func(a, b *tsNode) int {
			switch {
			case a.hasNot() == b.hasNot():
				return 0
			case b.hasNot():
				return -1
			}
			return 1
		})
		var kept *tsNode
		left := maxArmKeys
		for _, c := range all {
			if left -= c.lexemes(); left < 0 {
				break
			}
			if kept == nil {
				kept = c
			} else {
				kept = &tsNode{op: tsAnd, a: kept, b: c}
			}
		}
		if kept == nil {
			kept = &tsNode{op: tsTrue}
		}
		alternatives[i], cut = kept, true
	}
	if !cut {
		return n
	}
	return orNodes(alternatives...)
}

// keyArm is one alternative of a query over the keys, with its size.
type keyArm struct {
	query string
	keys  int
}

// treeArms are the alternatives of n over the keys of prefix: n as a whole,
// or above maxQueryKeys each of its own.
func treeArms(n *tsNode, prefix, field string) []keyArm {
	if n == nil {
		return nil
	}
	arm := func(n *tsNode) keyArm {
		return keyArm{keyTree(n, prefix, field), n.lexemes() + 1} // the key of every row
	}
	if n.lexemes() < maxQueryKeys {
		return []keyArm{arm(n)}
	}
	var arms []keyArm
	seen := map[string]bool{} // the configurations have many words in common
	for _, alt := range n.branches(tsOr) {
		if a := arm(alt); !seen[a.query] {
			seen[a.query] = true
			arms = append(arms, a)
		}
	}
	return arms
}

func runsArm(prefix, field, value string) keyArm {
	return keyArm{keyRuns(prefix, field, value), min(maxArmKeys, len(value)/3+1)}
}

// buildKeyQueries turns the text filters of p into queries over the search
// keys of the prefixes. A query may find too much (a phrase becomes all
// its words, a value all its runs of three characters, a long filter its
// beginning), never too little: the page statement compares every
// candidate with the filters themselves.
func buildKeyQueries(p db.SearchMessagesPageParams, text db.SearchTextRow, prefixes []int64) (keyQueries, error) {
	k := keyQueries{messages: []string{}, attachments: []string{}, envelopes: []string{}}
	words, err := fullTextQuery([]string{text.Simple, text.German, text.English}, holdMode)
	if err != nil {
		return k, err
	}
	words = firstLexemes(tokenTree(withoutLongLexemes(words), holdMode))
	// The token arms of sealed rows, as searchTokens built them.
	tokens := map[*string]*tsNode{}
	for _, t := range []*string{p.QueryTokens, p.PatternTokens, p.FromTokens, p.ToTokens, p.AttachmentTokens, p.EnvelopeTokens} {
		if t == nil {
			continue
		}
		n, err := parseTSQuery(*t)
		if err != nil {
			return k, err
		}
		tokens[t] = firstLexemes(n)
	}
	filters := []struct {
		pattern, tokens *string
		field, value    string
	}{
		{p.FromPattern, p.FromTokens, "f", text.FromAddr},
		{p.ToPattern, p.ToTokens, "r", text.ToAddr},
		{p.AttachmentPattern, p.AttachmentTokens, "a", text.Attachment},
	}
	for _, id := range prefixes {
		x := strconv.FormatInt(id, 10)
		var fields []string
		for _, f := range filters {
			if f.pattern != nil {
				fields = append(fields, anyKey(x, keyRuns(x, f.field, f.value), keyTree(tokens[f.tokens], x, "x")))
			}
		}
		if p.Query == nil {
			k.messages = append(k.messages, strings.Join(fields, " & "))
			continue
		}
		full, sealed := treeArms(words, x, "t"), treeArms(tokens[p.QueryTokens], x, "x")
		arms := slices.Concat(full, []keyArm{runsArm(x, "s", text.Query), runsArm(x, "f", text.Query)}, sealed, treeArms(tokens[p.PatternTokens], x, "x"))
		queries := anyKeys(x, arms)
		k.perPrefix = max(k.perPrefix, len(queries))
		for _, q := range queries {
			k.messages = append(k.messages, strings.Join(append([]string{q}, fields...), " & "))
		}
		k.attachments = append(k.attachments, anyKeys(x, slices.Concat(full, sealed))...)
	}
	if p.ToPattern != nil {
		for _, id := range p.EnvelopeAccounts {
			x := strconv.FormatInt(id, 10)
			k.envelopes = append(k.envelopes, anyKey(x, keyRuns(x, "r", text.ToAddr), keyTree(tokens[p.EnvelopeTokens], x, "x")))
		}
	}
	return k, nil
}

// anyKeys is anyKey in as many queries as maxQueryKeys asks for. A row can
// match more than one of them.
func anyKeys(prefix string, arms []keyArm) []string {
	var out, queries []string
	keys := 0
	for _, a := range arms {
		if len(queries) > 0 && keys+a.keys > maxQueryKeys {
			out = append(out, anyKey(prefix, queries...))
			queries, keys = nil, 0
		}
		queries, keys = append(queries, a.query), keys+a.keys
	}
	return append(out, anyKey(prefix, queries...))
}

// anyKey joins the non-empty queries by OR, with the key of the rows of
// prefix that were too large to have keys.
func anyKey(prefix string, queries ...string) string {
	queries = slices.DeleteFunc(queries, func(q string) bool { return q == "" })
	return "(" + strings.Join(append(queries, quoteLexeme(prefix+"!")), " | ") + ")"
}

// keyRuns is the query for the rows of prefix whose field contains the
// value, in lower case: every third run of three characters and the last
// one, for a long value those of its beginning (maxArmKeys). A shorter
// value than a run is the beginning of one, and an empty one is in every
// row.
func keyRuns(prefix, field, value string) string {
	r := []rune(value)
	r = r[:min(len(r), 3*maxArmKeys)]
	switch {
	case len(r) == 0:
		return quoteLexeme(prefix + "*")
	case len(r) < 3:
		return quoteLexeme(prefix+field+value) + ":*"
	}
	var parts []string
	for i := 0; i+3 <= len(r); i += 3 {
		parts = append(parts, quoteLexeme(prefix+field+string(r[i:i+3])))
	}
	if len(r)%3 != 0 {
		parts = append(parts, quoteLexeme(prefix+field+string(r[len(r)-3:])))
	}
	return "(" + strings.Join(parts, " & ") + ")"
}

// keyTree is the query n over the keys of prefix; "" for nil. A negation
// is asked together with the key that every row of prefix has: alone it
// would find the rows of all others.
func keyTree(n *tsNode, prefix, field string) string {
	return keyTreeOf(n, prefix, func(l string) string { return field + l })
}

// keyTreeOf is keyTree with key as the key of a lexeme without its prefix.
func keyTreeOf(n *tsNode, prefix string, key func(string) string) string {
	if n == nil {
		return ""
	}
	every := prefix + "*"
	if n.op == tsTrue {
		return quoteLexeme(every)
	}
	var b strings.Builder
	n.render(&b, func(l string) string {
		return prefix + key(l)
	})
	if n.hasNot() {
		return "(" + quoteLexeme(every) + " & " + b.String() + ")"
	}
	return b.String()
}

// likeValue takes back likePattern.
func likeValue(pattern *string) string {
	if pattern == nil {
		return ""
	}
	v := strings.TrimSuffix(strings.TrimPrefix(*pattern, "%"), "%")
	var b strings.Builder
	for i := 0; i < len(v); i++ {
		if v[i] == '\\' && i+1 < len(v) {
			i++
		}
		b.WriteByte(v[i])
	}
	return b.String()
}
