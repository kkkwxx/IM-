package profile

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"

	"im/internal/store"
)

const contactPageSize = 20

type contactStore interface {
	Contact(context.Context, string, string) (store.Contact, error)
	ChangeContact(context.Context, string, string, uint64, string) (store.Contact, error)
	ListContacts(context.Context, string, string, uint64, int) ([]store.Contact, error)
	PendingContacts(context.Context, string) (int, error)
}

type contactHandlers struct {
	store   contactStore
	changed func(context.Context, string, string)
}

func RegisterContacts(mux *http.ServeMux, st contactStore, secret []byte, changed func(context.Context, string, string)) {
	h := &contactHandlers{store: st, changed: changed}
	mux.HandleFunc("GET /contacts", requireAuth(secret, h.list))
	mux.HandleFunc("GET /contacts/pending", requireAuth(secret, h.pending))
	mux.HandleFunc("GET /contacts/relationship", requireAuth(secret, h.relationship))
	mux.HandleFunc("PUT /contacts/relationship", requireAuth(secret, h.change))
}

type contactJSON struct {
	profileJSON
	State    string `json:"state"`
	Incoming bool   `json:"incoming"`
	Version  string `json:"version"`
}

func publicContact(c store.Contact) contactJSON {
	return contactJSON{publicProfile(c.Profile), c.State, c.Incoming, strconv.FormatUint(c.Version, 10)}
}

func writeContactError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrContactConflict):
		writeError(w, http.StatusConflict, "contact_conflict")
	case errors.Is(err, store.ErrContactForbidden):
		writeError(w, http.StatusForbidden, "contact_forbidden")
	case errors.Is(err, store.ErrContactUserNotFound):
		writeError(w, http.StatusNotFound, "user_not_found")
	case errors.Is(err, store.ErrContactSelf):
		writeError(w, http.StatusBadRequest, "invalid_contact_uid")
	default:
		writeInternalError(w, err)
	}
}

func (h *contactHandlers) list(w http.ResponseWriter, r *http.Request, uid string) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	view := params.Get("view")
	if err != nil || (view != "friends" && view != "incoming" && view != "outgoing") {
		writeError(w, http.StatusBadRequest, "invalid_view")
		return
	}
	var after uint64
	if cursor := params.Get("after"); cursor != "" {
		after, err = strconv.ParseUint(cursor, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_cursor")
			return
		}
	}
	rows, err := h.store.ListContacts(r.Context(), uid, view, after, contactPageSize+1)
	if err != nil {
		writeContactError(w, err)
		return
	}
	page := struct {
		Contacts   []contactJSON `json:"contacts"`
		NextCursor string        `json:"next_cursor,omitempty"`
	}{Contacts: make([]contactJSON, 0, min(len(rows), contactPageSize))}
	if len(rows) > contactPageSize {
		rows = rows[:contactPageSize]
		page.NextCursor = strconv.FormatUint(rows[len(rows)-1].PeerID, 10)
	}
	for _, row := range rows {
		page.Contacts = append(page.Contacts, publicContact(row))
	}
	writeJSON(w, http.StatusOK, page)
}

func (h *contactHandlers) pending(w http.ResponseWriter, r *http.Request, uid string) {
	count, err := h.store.PendingContacts(r.Context(), uid)
	if err != nil {
		writeContactError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"count": count})
}

func (h *contactHandlers) relationship(w http.ResponseWriter, r *http.Request, uid string) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	peer := params.Get("uid")
	if err != nil || peer == "" || !validNameLength(peer) {
		writeError(w, http.StatusBadRequest, "invalid_contact_uid")
		return
	}
	contact, err := h.store.Contact(r.Context(), uid, peer)
	if err != nil {
		writeContactError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, publicContact(contact))
}

func (h *contactHandlers) change(w http.ResponseWriter, r *http.Request, uid string) {
	var body struct {
		UID     string `json:"uid"`
		Version string `json:"version"`
		Action  string `json:"action"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if body.UID == "" || !validNameLength(body.UID) {
		writeError(w, http.StatusBadRequest, "invalid_contact_uid")
		return
	}
	version, err := strconv.ParseUint(body.Version, 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_version")
		return
	}
	switch body.Action {
	case "apply", "accept", "reject", "remove":
	default:
		writeError(w, http.StatusBadRequest, "invalid_action")
		return
	}
	contact, err := h.store.ChangeContact(r.Context(), uid, body.UID, version, body.Action)
	if err != nil {
		writeContactError(w, err)
		return
	}
	if h.changed != nil {
		h.changed(r.Context(), uid, contact.Profile.UID)
	}
	writeJSON(w, http.StatusOK, publicContact(contact))
}
