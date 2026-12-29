package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/store/db"
)

// Snippet highlight markers (Unicode private use area). Clients split the
// snippet on them instead of interpreting any markup.
const (
	HighlightStart = ""
	HighlightEnd   = ""
)

// SearchFilter selects messages for a listing. Empty fields are ignored,
// except Scope: only messages found in its accounts are listed, and an
// empty Scope lists nothing. To list one account, narrow the scope to it
// (Scope.Only, Scope.OwnAccount); Folder is a folder name within the
// scope's accounts.
type SearchFilter struct {
	Scope  Scope
	Query  string
	Folder string
	// From, To and Attachment match a substring of the sender, of a To or
	// Cc recipient, or of an attachment file name, in any case.
	From       string
	To         string
	Attachment string
	// HasAttachment lists only messages with an attachment. Attachment
	// implies it.
	HasAttachment bool
	// Thread lists only the messages of one thread (a thread key from
	// MessageSummary.Thread).
	Thread string
	After  *time.Time
	Before *time.Time
	// Gone lists only messages no longer on any server: the IMAP locations
	// in the scope's accounts exist and are all gone.
	Gone bool
	// Cursor continues a previous page (the last row's SortAt and SHA256).
	CursorAt  *time.Time
	CursorSHA string
	Limit     int
	// plainArms leaves the token arms of content encryption (#22) out:
	// the plaintext pass of a legal hold, whose sealed rows the sealed
	// pass matches (sealedHoldPass, content_holds.go).
	plainArms bool
	// noSummary leaves out what only a listing shows: the snippet and
	// text_match (pklnx/archivum#95). Hold matching
	// (holdPage) reads only the hash and the sort time.
	noSummary bool
}

// MessageSummary is one row of a listing.
type MessageSummary struct {
	SHA256  string
	Size    int64
	Subject string
	From    string
	SentAt  *time.Time
	SortAt  time.Time
	Snippet string
	// HasAttachment is false for messages not reindexed since attachments
	// were recorded.
	HasAttachment bool
	// Thread and Count are set by SearchThreads: the thread key and the
	// number of the thread's messages that match the filter.
	Thread string
	Count  int64
	// Gone: the row is only in the archive, by exactly the predicate of
	// SearchFilter.Gone with the listing's Scope. Set by SearchMessages and
	// SearchThreads only.
	Gone bool
	// MatchedAttachment is set by SearchMessages and SearchThreads when
	// only an attachment matched the query, not the message itself
	// (subject, sender, body): the matching attachment with the lowest part
	// index. Snippet then comes from its text.
	MatchedAttachment *MatchedAttachment
}

// MatchedAttachment is the attachment a search result matched by: its part
// index (as in Message.Parts) and file name.
type MatchedAttachment struct {
	Part     int
	Filename string
}

// SearchMessages lists messages newest first, optionally filtered by a
// full-text query, account, folder, sender, recipient, attachment, thread
// and date range.
func (s *Store) SearchMessages(ctx context.Context, f SearchFilter) ([]MessageSummary, error) {
	p, err := s.searchParams(ctx, f)
	if err != nil {
		return nil, err
	}
	if empty, err := s.threadEmpty(ctx, f.Scope, p); err != nil || empty {
		return []MessageSummary{}, err
	}
	page, err := s.textPage(ctx, f.Scope, p, false)
	if err != nil {
		return nil, err
	}
	return s.summaries(p, page)
}

// summaries turns the rows of a page into list entries: it opens sealed
// rows (#22). The snippets of a query are in page already (finish).
func (s *Store) summaries(p db.SearchMessagesPageParams, page textRows) ([]MessageSummary, error) {
	out := make([]MessageSummary, 0, len(page.rows))
	for i, r := range page.rows {
		m := MessageSummary{
			SHA256: r.Sha256, Size: r.Size, Subject: deref(r.Subject), From: deref(r.FromAddr),
			SentAt: r.SentAt, SortAt: derefTime(r.SortAt), Snippet: r.Snippet, HasAttachment: r.HasAttachment, Gone: r.Gone,
		}
		if r.thread != "" {
			m.Thread, m.Count = r.thread, max(page.counts[r.thread], 1)
		}
		if a, ok := page.attachments[i]; ok {
			m.MatchedAttachment = &a
		}
		if err := s.openSummary(&m, p.Query, r.CryptVersion, r.StoreID, r.SealedMeta); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// holdHit is one row of a hold's search page: what matchHold stores and
// what moves its cursor.
type holdHit struct {
	SHA256 string
	SortAt time.Time
}

// holdPage is SearchMessages for hold matching (pklnx/archivum#95): the
// same filter, but no snippet, no sealed summary and no attachment
// snippets, which a hold never reads. more is false when these are the
// last matches. A filter with a text reads all its candidates again for
// every page, so the pages are large (holdMatchPage).
func (s *Store) holdPage(ctx context.Context, f SearchFilter) (page []holdHit, more bool, err error) {
	p, err := s.searchParams(ctx, f)
	if err != nil {
		return nil, false, err
	}
	p.RowLimit = int32(holdMatchPage) //nolint:gosec // small
	found, err := s.textPage(ctx, f.Scope, p, false)
	if err != nil {
		return nil, false, err
	}
	page = make([]holdHit, len(found.rows))
	for i, r := range found.rows {
		page[i] = holdHit{SHA256: r.Sha256, SortAt: derefTime(r.SortAt)}
	}
	return page, len(page) >= int(p.RowLimit), nil
}

// SearchThreads lists one row per thread, newest first: the newest message
// of the thread that matches the filter, with the number of matches in the
// thread. Its cursor works like SearchMessages'.
func (s *Store) SearchThreads(ctx context.Context, f SearchFilter) ([]MessageSummary, error) {
	p, err := s.searchParams(ctx, f)
	if err != nil {
		return nil, err
	}
	if empty, err := s.threadEmpty(ctx, f.Scope, p); err != nil || empty {
		return []MessageSummary{}, err
	}
	page, err := s.textPage(ctx, f.Scope, p, true)
	if err != nil {
		return nil, err
	}
	return s.summaries(p, page)
}

// threadRow is a row of a page of threads as a listRow.
func threadRow(r db.SearchThreadsPageRow) listRow {
	return listRow{thread: r.ThreadKey, SearchMessagesPageRow: db.SearchMessagesPageRow{
		Sha256: r.Sha256, Size: r.Size, Subject: r.Subject, FromAddr: r.FromAddr, SentAt: r.SentAt, SortAt: r.SortAt,
		HasAttachment: r.HasAttachment, StoreID: r.StoreID, CryptVersion: r.CryptVersion, SealedMeta: r.SealedMeta,
		Snippet: r.Snippet, Gone: r.Gone, TextMatch: r.TextMatch,
	}}
}

func threadKeys(rows []listRow) []string {
	keys := make([]string, len(rows))
	for i, r := range rows {
		keys[i] = r.thread
	}
	return keys
}

// openSummary shows a sealed list row (#22) as its plaintext form:
// subject and From from its sealed_meta, and without a query the preview
// as the snippet, which for a plaintext row is the first 240 characters
// of its body. The snippet of a query comes from its decrypted body
// (longSnippets). A plaintext row stays as it is.
func (s *Store) openSummary(m *MessageSummary, query *string, version int16, store int64, sealed []byte) error {
	c, err := s.rowContent(version, store, m.SHA256, sealed)
	if err != nil || c == nil {
		return err
	}
	m.Subject, m.From = c.Subject, c.From
	if query == nil {
		m.Snippet = c.Preview
	}
	return nil
}

// searchParams turns a filter into query parameters, those of the address
// arm (#128) and the token arms (#22) included.
func (s *Store) searchParams(ctx context.Context, f SearchFilter) (db.SearchMessagesPageParams, error) {
	p := searchParams(f)
	ap, err := s.addressParams(f.Scope)
	if err != nil {
		return p, err
	}
	p.ScopeAddressAccounts, p.ScopeAddressKeys, p.ScopeAddressFrom, p.ScopeAddressUntil = ap.accounts, ap.keys, ap.from, ap.until
	if !f.plainArms {
		if err := s.searchTokens(ctx, &p, f); err != nil {
			return p, err
		}
	}
	return p, nil
}

// The scope's folders go into every location predicate, and its period
// narrows After and Before (#393).
func searchParams(f SearchFilter) db.SearchMessagesPageParams {
	all, folderAccounts, folders := f.Scope.folderParams()
	after, before := f.Scope.clampPeriod(f.After, f.Before)
	p := db.SearchMessagesPageParams{
		Accounts: f.Scope.ids(), EnvelopeAccounts: f.Scope.envelopeIDs(), Folder: nonEmpty(f.Folder),
		ScopeAllFolderAccounts: all, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders,
		FromPattern: likePattern(f.From), ToPattern: likePattern(f.To), AttachmentPattern: likePattern(f.Attachment),
		HasAttachment: f.HasAttachment || strings.TrimSpace(f.Attachment) != "",
		Thread:        nonEmpty(f.Thread), After: after, Before: before, Gone: f.Gone, RowLimit: int32(min(max(f.Limit, 1), 500)), //nolint:gosec // clamped
		NoSummary: f.noSummary,
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		pattern := "%" + escapeLike(q) + "%"
		p.Query, p.Pattern = &q, &pattern
	}
	if f.CursorAt != nil && f.CursorSHA != "" {
		p.CursorAt, p.CursorSha = f.CursorAt, &f.CursorSHA
	}
	return p
}

// MessageLocation is one place where a message was found.
type MessageLocation struct {
	AccountID int64
	Account   string
	// OwnerID and Owner are the account's owner (ID and user name); not
	// the viewer for an account shared with them.
	OwnerID      int64
	Owner        string
	Folder       string
	UID          int64
	Flags        []string
	InternalDate *time.Time
	// Superseded: stored under an older UIDVALIDITY of the folder. The server
	// renumbered the folder since; the location is kept as history.
	Superseded bool
	// GoneAt is when a reconcile found the location missing on the server.
	GoneAt *time.Time
	// LastSeenAt is when the server last listed the location.
	LastSeenAt time.Time
	// Envelope is the SMTP envelope of a location in one of the viewer's
	// own smtp accounts.
	Envelope *Envelope
	// Filled: a location in an smtp account that a fill copied from IMAP
	// or an import of files added, not received over SMTP; it has no
	// envelope.
	Filled bool
	// Fill is the fill a filled location came from: its mailbox. Nil for
	// other locations, and for filled ones whose fill is unknown.
	Fill *LocationFill
	// Import is the import of files a filled location came from: its
	// label. Nil for other locations, and when it is unknown.
	Import *LocationImport
	// RetainUntil is when the location's retention period ends (#55); nil
	// when no rule covers it, so it is kept for ever.
	RetainUntil *time.Time
	// OnHold: an active legal hold's filter found the location's message,
	// or an active hold without a filter covers it. False does not mean
	// that it can be deleted. Admins only.
	OnHold bool
}

// LocationFill is the fill a location came from.
type LocationFill struct {
	ID             int64
	Username, Host string
}

// LocationImport is the import of files a location came from.
type LocationImport struct {
	ID    int64
	Label string
}

// MessageDetail is a message's stored metadata and locations.
type MessageDetail struct {
	MessageSummary
	// Store is the message store of the copy shown: of the copies with a
	// location in the scope, the one in the lowest store (#35). Its file
	// is the one to read.
	Store      int64
	MessageID  string
	StoredPath string
	// InReplyTo is the Message-ID this message answers; Thread its thread
	// key.
	InReplyTo string
	Thread    string
	// Accounts are the accounts of all its locations in the scope, by ID,
	// and LocationsTotal the number of these locations.
	Accounts       []LocationAccount
	LocationsTotal int64
	// Locations are the first of them, current ones first: up to
	// maxLocations, fewer when they are large.
	Locations []MessageLocation
	// RetainUntil is the latest end of the retention period over the
	// locations; nil when one of them has no rule, so the message is kept
	// for ever. A message is only deleted once every location (also other
	// users') has ended.
	RetainUntil *time.Time
}

// LocationAccount is what the locations of a message in one account say
// together.
type LocationAccount struct {
	AccountID int64
	OnHold    bool // one of them is on legal hold
}

// maxLocations is the most locations GetMessageDetail returns.
const maxLocations = 1000

// hashLookup runs fn, the lookups of a message by its hash or of the
// messages linked to it (ListConversation), in a read-only transaction
// with their plan settings (LocalHashLookup). fn uses only q: whatever else
// the caller needs from the database it reads before or after, so that no
// lookup waits for a second connection.
func (s *Store) hashLookup(ctx context.Context, fn func(q *db.Queries) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.q.WithTx(tx)
	if err := q.LocalHashLookup(ctx); err != nil {
		return err
	}
	return fn(q)
}

// summaryParams are the parameters of GetMessageSummary for a message in
// the scope, with the scope's address entries ap.
func summaryParams(sc Scope, ap addrParams, sha256 string) db.GetMessageSummaryParams {
	all, folderAccounts, folders := sc.folderParams()
	return db.GetMessageSummaryParams{
		Sha256: sha256, Accounts: sc.ids(), ScopeAllFolderAccounts: all, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders, ScopeAfter: sc.after, ScopeBefore: sc.before,
		ScopeAddressAccounts: ap.accounts, ScopeAddressKeys: ap.keys, ScopeAddressFrom: ap.from, ScopeAddressUntil: ap.until,
	}
}

// hashKey matches a thread key in the form of a message hash: the key of a
// message without a thread ID, or the thread ID of one that has this form.
var hashKey = regexp.MustCompile(`^[0-9a-f]{64}$`)

// threadEmpty reports that a list with the thread key of p has no rows,
// without running it: the key has the form of a hash, the scope sees no
// message with this hash, and no message has this text as its thread ID
// (pklnx/archivum#262). Both questions are always asked, so that a hash
// nobody has and one only others have take the same path. It only skips a
// list that would be empty; otherwise the list decides what is shown.
func (s *Store) threadEmpty(ctx context.Context, sc Scope, p db.SearchMessagesPageParams) (bool, error) {
	if p.Thread == nil || !hashKey.MatchString(*p.Thread) {
		return false, nil
	}
	ap := addrParams{accounts: p.ScopeAddressAccounts, keys: p.ScopeAddressKeys, from: p.ScopeAddressFrom, until: p.ScopeAddressUntil}
	empty := false
	err := s.hashLookup(ctx, func(q *db.Queries) error {
		_, err := q.GetMessageSummary(ctx, summaryParams(sc, ap, *p.Thread))
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		seen := err == nil
		isID, err := q.HashIsThreadID(ctx, *p.Thread)
		empty = !seen && !isID
		return err
	})
	return empty, err
}

// MessageAccess is what checking access to a message before a turn or a
// download needs: the copy's store and size, the number of visible
// locations in the scope, and the scope's accounts among them.
type MessageAccess struct {
	Store      int64
	Size       int64
	Locations  int
	AccountIDs []int64
}

// GetMessageAccess checks that the scope sees the message, opens a sealed
// row's metadata so missing content keys fail as in GetMessageDetail, and
// returns the copy's store and size, the number of visible locations and
// their account IDs without loading the locations.
func (s *Store) GetMessageAccess(ctx context.Context, sc Scope, sha256 string) (MessageAccess, error) {
	ap, err := s.addressParams(sc)
	if err != nil {
		return MessageAccess{}, err
	}
	var r db.GetMessageSummaryRow
	err = s.hashLookup(ctx, func(q *db.Queries) error {
		var err error
		r, err = q.GetMessageSummary(ctx, summaryParams(sc, ap, sha256))
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return MessageAccess{}, ErrNotFound
	}
	if err != nil {
		return MessageAccess{}, err
	}
	if _, err := s.rowContent(r.CryptVersion, r.StoreID, r.Sha256, r.SealedMeta); err != nil {
		return MessageAccess{}, err
	}
	return MessageAccess{
		Store:      r.StoreID,
		Size:       r.Size,
		Locations:  int(r.Locations),
		AccountIDs: r.AccountIds,
	}, nil
}

// GetMessageDetail returns the metadata of one message in the scope's
// accounts, what all its locations say together, and the first of them.
// Messages found in none of the accounts, or outside the scope's folders or
// period, are ErrNotFound.
func (s *Store) GetMessageDetail(ctx context.Context, sc Scope, sha256 string) (*MessageDetail, error) {
	all, folderAccounts, folders := sc.folderParams()
	ap, err := s.addressParams(sc)
	if err != nil {
		return nil, err
	}
	var r db.GetMessageSummaryRow
	var facts []db.LocationFactsRow
	var locs []db.ListLocationsRow
	err = s.hashLookup(ctx, func(q *db.Queries) error {
		var err error
		if r, err = q.GetMessageSummary(ctx, summaryParams(sc, ap, sha256)); err != nil {
			return err
		}
		facts, err = q.LocationFacts(ctx, db.LocationFactsParams{
			Sha256: sha256, Accounts: sc.ids(),
			ScopeAllFolderAccounts: all, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders, ScopeAfter: sc.after, ScopeBefore: sc.before,
			ScopeAddressAccounts: ap.accounts, ScopeAddressKeys: ap.keys, ScopeAddressFrom: ap.from, ScopeAddressUntil: ap.until,
		})
		if err != nil {
			return err
		}
		return InPages(ctx, maxLocations, func(size int) error {
			var err error
			locs, err = q.ListLocations(ctx, db.ListLocationsParams{
				Sha256: sha256, Accounts: sc.ids(), EnvelopeAccounts: sc.envelopeIDs(), RowLimit: clampInt32(size),
				ScopeAllFolderAccounts: all, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders, ScopeAfter: sc.after, ScopeBefore: sc.before,
				ScopeAddressAccounts: ap.accounts, ScopeAddressKeys: ap.keys, ScopeAddressFrom: ap.from, ScopeAddressUntil: ap.until,
			})
			return err
		})
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	d := &MessageDetail{
		MessageSummary: MessageSummary{
			SHA256: r.Sha256, Size: r.Size, Subject: deref(r.Subject), From: deref(r.FromAddr),
			SentAt: r.SentAt, SortAt: derefTime(r.SortAt),
		},
		Store: r.StoreID, MessageID: deref(r.MessageID), StoredPath: r.StoredPath, InReplyTo: deref(r.InReplyTo), Thread: r.ThreadKey,
		Locations: make([]MessageLocation, 0, len(locs)),
	}
	// A sealed row (#22): its fields from sealed_meta. Thread stays the
	// row's thread key, for a sealed row its thread tag, which the thread
	// filter and SearchThreads use too.
	c, err := s.rowContent(r.CryptVersion, r.StoreID, r.Sha256, r.SealedMeta)
	if err != nil {
		return nil, err
	}
	if c != nil {
		d.Subject, d.From, d.MessageID, d.InReplyTo = c.Subject, c.From, c.MessageID, c.InReplyTo
	}
	keptForever := false
	for _, f := range facts {
		d.Accounts = append(d.Accounts, LocationAccount{AccountID: f.AccountID, OnHold: f.OnHold})
		d.LocationsTotal += f.Locations
		keptForever = keptForever || f.KeptForever
		if d.RetainUntil == nil || f.RetainUntil.After(*d.RetainUntil) {
			d.RetainUntil = &f.RetainUntil
		}
	}
	if keptForever {
		d.RetainUntil = nil
	}
	for _, l := range locs {
		loc, err := s.messageLocation(l)
		if err != nil {
			return nil, err
		}
		d.Locations = append(d.Locations, loc)
	}
	return d, nil
}

func (s *Store) messageLocation(l db.ListLocationsRow) (MessageLocation, error) {
	loc := MessageLocation{
		AccountID: l.AccountID, Account: l.Account, OwnerID: l.OwnerID, Owner: l.Owner, Folder: l.Folder, UID: l.Uid, Flags: l.Flags, InternalDate: l.InternalDate, Superseded: l.Superseded,
		GoneAt: l.GoneAt, LastSeenAt: l.LastSeenAt, OnHold: l.OnHold, Filled: l.Filled,
	}
	if l.FillID != nil {
		loc.Fill = &LocationFill{ID: *l.FillID, Username: deref(l.FillUsername), Host: deref(l.FillHost)}
	}
	if l.ImportID != nil {
		loc.Import = &LocationImport{ID: *l.ImportID, Label: deref(l.ImportLabel)}
	}
	if !l.KeptForever {
		until := l.RetainUntil
		loc.RetainUntil = &until
	}
	if l.EnvelopeLocation != nil {
		loc.Envelope = &Envelope{MailFrom: deref(l.MailFrom), RcptTo: l.RcptTo, ReceivedAt: derefTime(l.ReceivedAt), HELO: deref(l.Helo)}
		if l.ClientIp != nil {
			loc.Envelope.ClientIP = *l.ClientIp
		}
		// A sealed envelope (#22), bound to its location.
		e, err := s.envelopeOf(orZero(l.EnvelopeCryptVersion), *l.EnvelopeLocation, l.EnvelopeSealed)
		if err != nil {
			return MessageLocation{}, err
		}
		if e != nil {
			loc.Envelope.MailFrom, loc.Envelope.RcptTo, loc.Envelope.HELO = e.MailFrom, e.RcptTo, e.HELO
		}
	}
	return loc, nil
}

// Relation of a conversation member to the message it was listed for.
const (
	RelationSelf   = "self"
	RelationParent = "parent" // the message it answers
	RelationReply  = "reply"  // answers it, or names it in References
	RelationThread = "thread" // another message of the thread
)

// ConversationEntry is one message of a conversation.
type ConversationEntry struct {
	SHA256   string
	Subject  string
	From     string
	SentAt   *time.Time
	SortAt   time.Time
	Relation string
}

// Conversation is the conversation of a message, oldest first. Truncated
// says that older messages beyond the limit were left out; Total counts
// them all.
type Conversation struct {
	Messages  []ConversationEntry
	Total     int64
	Truncated bool
}

// MaxConversation is the number of messages GetConversation returns.
const MaxConversation = 200

// GetConversation returns the messages of a message's thread and its
// direct parent and replies found in the scope's accounts. Like
// GetMessageDetail, a message outside the scope is ErrNotFound.
func (s *Store) GetConversation(ctx context.Context, sc Scope, sha256 string) (*Conversation, error) {
	ids := sc.ids()
	all, folderAccounts, folders := sc.folderParams()
	ap, err := s.addressParams(sc)
	if err != nil {
		return nil, err
	}
	var me db.GetMessageSummaryRow
	err = s.hashLookup(ctx, func(q *db.Queries) error {
		var err error
		me, err = q.GetMessageSummary(ctx, summaryParams(sc, ap, sha256))
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	k, err := s.conversationKeys(ctx, ids, me)
	if err != nil {
		return nil, err
	}
	var rows []db.ListConversationRow
	err = s.hashLookup(ctx, func(q *db.Queries) error {
		var err error
		rows, err = q.ListConversation(ctx, db.ListConversationParams{
			Accounts: ids, Sha256: sha256, RowLimit: MaxConversation,
			ThreadKeys: k.threadKeys, MessageID: k.messageID, InReplyTo: k.inReplyTo, MessageIDTags: k.messageIDTags, InReplyToTags: k.inReplyToTags,
			ScopeAllFolderAccounts: all, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders, ScopeAfter: sc.after, ScopeBefore: sc.before,
			ScopeAddressAccounts: ap.accounts, ScopeAddressKeys: ap.keys, ScopeAddressFrom: ap.from, ScopeAddressUntil: ap.until,
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	// Every row carries the total; without a row it is 0.
	var total int64
	if len(rows) > 0 {
		total = rows[0].Total
	}
	c := &Conversation{Messages: make([]ConversationEntry, len(rows)), Total: total, Truncated: total > int64(len(rows))}
	for i, r := range rows {
		subject, from, err := s.subjectFrom(r.CryptVersion, r.StoreID, r.Sha256, r.SealedMeta, r.Subject, r.FromAddr)
		if err != nil {
			return nil, err
		}
		// The query returns the newest first.
		c.Messages[len(rows)-1-i] = ConversationEntry{
			SHA256: r.Sha256, Subject: subject, From: from,
			SentAt: r.SentAt, SortAt: derefTime(r.SortAt), Relation: r.Relation,
		}
	}
	return c, nil
}

// FolderCount is the number of distinct archived messages in a folder.
type FolderCount struct {
	Name         string
	Messages     int64
	LastSyncedAt *time.Time
	// LastReconciledAt is when the folder was last compared with the server.
	LastReconciledAt *time.Time
	// Delimiter is the IMAP hierarchy delimiter, "" if the server has none,
	// nil while unknown and for import and smtp folders.
	Delimiter *string
}

// AccountFolders is an account with its folders, for navigation.
type AccountFolders struct {
	ID   int64
	Name string
	// OwnerID and Owner are the account's owner (ID and user name).
	OwnerID int64
	Owner   string
	Kind    AccountKind
	Enabled bool
	Removed bool
	// Auth and OAuthProvider are how the account signs in
	// (pklnx/archivum#3); OAuthRefused is set while the provider refuses
	// its grant.
	Auth          AccountAuth
	OAuthProvider string
	OAuthRefused  bool
	// ContentEncryption is the account's content encryption (#22): off,
	// enabling, on or disabling.
	ContentEncryption string
	Folders           []FolderCount
	// FoldersOmitted: Folders is empty because the lists of all accounts
	// are too large for one answer.
	FoldersOmitted bool
}

// ListAccountFolders returns the scope's accounts with their folders and
// counts, ordered by owner name, account name and ID: only the scope's
// folders, and with a period only its messages (#393). When they are too
// large for one answer (WithReadLimit), the largest folder lists are left
// out.
func (s *Store) ListAccountFolders(ctx context.Context, sc Scope) ([]AccountFolders, error) {
	all, folderAccounts, folders := sc.folderParams()
	omit := []int64{}
	var rows []db.ListFolderCountsRow
	read := func() (err error) {
		// Accounts read by address (#128) get no folder here (they are in
		// neither folder list); addressFolderCounts adds their journal
		// folder.
		rows, err = s.q.ListFolderCounts(ctx, db.ListFolderCountsParams{
			Accounts: sc.ids(), ScopeAllFolderAccounts: all, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders, ScopeAfter: sc.after, ScopeBefore: sc.before,
		})
		return err
	}
	err := attempt(ctx, read)
	if mustShorten(ctx, err) {
		sizes, serr := s.q.FolderListSizes(dropped(ctx), db.FolderListSizesParams{
			Accounts: sc.ids(), ScopeAllFolderAccounts: all, ScopeFolderAccounts: folderAccounts, ScopeFolders: folders, RowCost: folderRowCost,
		})
		if serr != nil {
			return nil, serr
		}
		omit = tooLarge(sizes, func(r db.FolderListSizesRow) (int64, int64) { return r.AccountID, r.Size })
		// Without folders an account is in none of the three.
		all, folderAccounts, folders = withoutAccounts(omit, all, folderAccounts, folders)
		err = read()
	}
	if err != nil {
		return nil, err
	}
	var out []AccountFolders
	for _, r := range rows {
		// By ID: two owners may each have an account of this name.
		if len(out) == 0 || out[len(out)-1].ID != r.ID {
			out = append(out, AccountFolders{
				ID: r.ID, Name: r.Account, OwnerID: r.OwnerID, Owner: r.Owner, Kind: AccountKind(r.Kind), Enabled: r.Enabled, Removed: r.Removed,
				Auth: AccountAuth(r.Auth), OAuthProvider: deref(r.OauthProvider), OAuthRefused: r.OauthRefused,
				ContentEncryption: r.ContentEncryption, Folders: []FolderCount{}, FoldersOmitted: slices.Contains(omit, r.ID),
			})
		}
		if r.Folder != nil {
			a := &out[len(out)-1]
			a.Folders = append(a.Folders, FolderCount{
				Name: *r.Folder, Messages: r.Messages, LastSyncedAt: r.LastSyncedAt, LastReconciledAt: r.LastReconciledAt,
				Delimiter: r.Delimiter,
			})
		}
	}
	if err := s.addressFolderCounts(ctx, sc, out); err != nil {
		return nil, err
	}
	return out, nil
}

// withoutAccounts takes accounts out of the lists of Scope.folderParams.
func withoutAccounts(accounts, all, folderAccounts, folders []int64) (_, _, _ []int64) {
	keepAll, keepAccounts, keepFolders := []int64{}, []int64{}, []int64{}
	for _, a := range all {
		if !slices.Contains(accounts, a) {
			keepAll = append(keepAll, a)
		}
	}
	for i, a := range folderAccounts {
		if !slices.Contains(accounts, a) {
			keepAccounts, keepFolders = append(keepAccounts, a), append(keepFolders, folders[i])
		}
	}
	return keepAll, keepAccounts, keepFolders
}

// IndexVersion is the version of the extraction behind IndexData. Rows
// with a lower index_version are filled again by reindex. Version 2 added
// recipients and attachments, version 3 the links between replies; rows
// from before version 2 stay at 0.
const IndexVersion = 3

// IndexData is what search needs from a message beyond its headers.
type IndexData struct {
	BodyText string // plain text for full-text search
	To       string // decoded To header
	Cc       string // decoded Cc header
	// AttachmentNames are sanitized file names without newlines.
	AttachmentNames []string
	HasAttachment   bool
	// InReplyTo, ReferenceIDs and ThreadID link replies to their originals
	// (message IDs without angle brackets).
	InReplyTo    string
	ReferenceIDs []string
	ThreadID     string
}

// referenceIDs never returns nil: reference_ids is NOT NULL.
func (d IndexData) referenceIDs() []string {
	if d.ReferenceIDs == nil {
		return []string{}
	}
	return d.ReferenceIDs
}

// attachmentNames joins file names for the attachment_names column.
func (d IndexData) attachmentNames() string { return strings.Join(d.AttachmentNames, "\n") }

// Unindexed is a copy of a message whose index data is missing or from
// an older IndexVersion.
type Unindexed struct {
	SHA256     string
	Store      int64
	StoredPath string
}

// Key is the copy's key.
func (u Unindexed) Key() MessageKey { return MessageKey{Store: u.Store, SHA256: u.SHA256} }

// ListUnindexed returns up to limit copies below IndexVersion whose key
// (store, hash) sorts after the given one. Passing the last key of each
// batch walks the table once, store by store; every copy of a hash is returned (#35).
func (s *Store) ListUnindexed(ctx context.Context, after MessageKey, limit int) ([]Unindexed, error) {
	rows, err := s.q.ListUnindexed(ctx, db.ListUnindexedParams{
		IndexVersion: IndexVersion, After: after.SHA256, AfterStore: after.Store, RowLimit: int32(min(max(limit, 1), 10000)), //nolint:gosec // clamped
	})
	if err != nil {
		return nil, err
	}
	out := make([]Unindexed, 0, len(rows))
	for _, r := range rows {
		out = append(out, Unindexed{SHA256: r.Sha256, Store: r.StoreID, StoredPath: r.StoredPath})
	}
	return out, nil
}

// HasUnindexed reports whether any message needs a reindex.
func (s *Store) HasUnindexed(ctx context.Context) (bool, error) {
	return s.q.HasUnindexed(ctx, IndexVersion)
}

// Indexed is the extracted index data of one copy of a message.
type Indexed struct {
	SHA256 string
	Store  int64
	IndexData
}

// SetIndexData stores extracted index data for a batch of messages in one
// transaction and returns how many rows it updated. Rows that a newer
// version already extracted stay as they are. The rows are locked by hash,
// then store, like those of a deletion batch, whatever the order of batch,
// so the two cannot deadlock. Each row keeps its form
// (#22): it is locked FOR NO KEY UPDATE, after the accounts of the
// batch's account stores (FOR KEY SHARE, the order a purge takes), and a
// sealed row's index data is sealed again with its tokens and tags, its
// other content opened from its sealed_meta.
func (s *Store) SetIndexData(ctx context.Context, batch []Indexed) (int, error) {
	batch, err := s.fitIndexed(ctx, batch)
	if err != nil {
		return 0, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.q.WithTx(tx)
	batch = slices.SortedFunc(slices.Values(batch), func(a, b Indexed) int {
		return cmp.Or(cmp.Compare(a.SHA256, b.SHA256), cmp.Compare(a.Store, b.Store))
	})
	stores := make([]int64, 0, len(batch))
	for _, m := range batch {
		if !slices.Contains(stores, m.Store) {
			stores = append(stores, m.Store)
		}
	}
	if err := lockStoreAccounts(ctx, q, stores...); err != nil {
		return 0, err
	}
	type sealedRow struct {
		m    Indexed
		meta []byte
	}
	var (
		updated int
		sealed  []sealedRow
	)
	for _, m := range batch {
		r, err := q.LockMessageForIndex(ctx, db.LockMessageForIndexParams{Sha256: m.SHA256, StoreID: m.Store})
		if isNoRows(err) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("lock message %s: %w", m.SHA256, err)
		}
		if r.IndexVersion >= IndexVersion {
			continue
		}
		if r.CryptVersion > 0 {
			sealed = append(sealed, sealedRow{m, r.SealedMeta})
			continue
		}
		n, err := q.SetIndexData(ctx, db.SetIndexDataParams{
			Sha256: m.SHA256, StoreID: m.Store, BodyText: m.BodyText, ToAddr: m.To, CcAddr: m.Cc,
			AttachmentNames: m.attachmentNames(), HasAttachment: m.HasAttachment,
			InReplyTo: m.InReplyTo, ReferenceIds: m.referenceIDs(), ThreadID: m.ThreadID, IndexVersion: IndexVersion,
		})
		if err != nil {
			return 0, fmt.Errorf("update message %s: %w", m.SHA256, err)
		}
		updated += int(n)
	}
	if len(sealed) > 0 {
		keys, x, err := s.indexer("the index data of a sealed message")
		if err != nil {
			return 0, err
		}
		contents := make([]messageContent, len(sealed))
		in := make([]lexemeInput, len(sealed))
		for i, r := range sealed {
			c, err := openMessageContent(keys, r.m.Store, r.m.SHA256, r.meta)
			if err != nil {
				return 0, err
			}
			c.To, c.Cc, c.AttachmentNames = r.m.To, r.m.Cc, r.m.AttachmentNames
			c.InReplyTo, c.ReferenceIDs, c.ThreadID = r.m.InReplyTo, r.m.ReferenceIDs, r.m.ThreadID
			c.Preview = preview(r.m.BodyText)
			contents[i], in[i] = c, lexemeInput{c.Subject, c.From, r.m.BodyText}
		}
		lex, err := contentLexemes(ctx, q, in)
		if err != nil {
			return 0, err
		}
		for i, r := range sealed {
			sm, err := sealMessage(keys, x, r.m.Store, r.m.SHA256, contents[i], r.m.BodyText, lex[i])
			if err != nil {
				return 0, err
			}
			n, err := q.SetSealedIndexData(ctx, db.SetSealedIndexDataParams{
				Sha256: r.m.SHA256, StoreID: r.m.Store, HasAttachment: r.m.HasAttachment, IndexVersion: IndexVersion,
				CryptKeyID: sm.keyID, SealedMeta: sm.meta, SealedBody: sm.body, Tokens: sm.tokens,
				IDTag: sm.idTag, InReplyToTag: sm.inReplyToTag, ReferenceTags: sm.referenceTags, ThreadTag: sm.threadTag,
			})
			if err != nil {
				return 0, fmt.Errorf("update message %s: %w", r.m.SHA256, err)
			}
			updated += int(n)
		}
	}
	return updated, tx.Commit(ctx)
}

func nonEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func derefTime(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

// likePattern returns an ILIKE pattern that matches s as a substring, or
// nil for an empty s.
func likePattern(s string) *string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	p := "%" + escapeLike(s) + "%"
	return &p
}

// escapeLike escapes LIKE wildcards so user input matches literally.
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}
