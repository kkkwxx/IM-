package group

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"im/internal/auth"
)

var testSecret = []byte("group-http-test-secret")

// httpFixture 内存 fake store + 真实 JWT，不依赖 MySQL/Redis。
type httpFixture struct {
	handler http.Handler
	store   *fakeGroupStore
	tokens  map[string]string
}

func newHTTPFixture(t *testing.T) *httpFixture {
	t.Helper()
	f := newFakeGroupStore("alice", "bob", "carol")
	h := NewHandlers(NewService(f), testSecret)
	tokens := map[string]string{}
	for _, uid := range []string{"alice", "bob", "carol"} {
		tok, err := auth.IssueAccessToken(uid, testSecret, time.Hour)
		if err != nil {
			t.Fatalf("IssueAccessToken(%s): %v", uid, err)
		}
		tokens[uid] = tok
	}
	return &httpFixture{handler: h.Routes(), store: f, tokens: tokens}
}

// do 发起请求；body 非 nil 时 JSON 编码；token 为空则不带 Authorization。
func (f *httpFixture) do(t *testing.T, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return rec
}

// createGroup 用 alice 建群，返回群 ID。
func (f *httpFixture) createGroup(t *testing.T, members []string) string {
	t.Helper()
	rec := f.do(t, "POST", "/groups", f.tokens["alice"], map[string]any{"name": "team", "members": members})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create group: code = %d, body = %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode create resp: %v", err)
	}
	return resp["id"].(string)
}

func decodeErr(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var resp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	code, ok := resp["error"]
	if !ok || code == "" {
		t.Fatalf("error body missing code: %s", rec.Body.String())
	}
	return code
}

// assertGroupTimeFields 校验群信息时间字段：created_at/updated_at 为 RFC3339；
// dissolved_at active 时为 null，解散后为 RFC3339。
func assertGroupTimeFields(t *testing.T, resp map[string]any, dissolved bool) {
	t.Helper()
	keys := []string{"created_at", "updated_at"}
	if dissolved {
		keys = append(keys, "dissolved_at")
	}
	for _, key := range keys {
		s, ok := resp[key].(string)
		if !ok || s == "" {
			t.Fatalf("%s = %v, want RFC3339 string", key, resp[key])
		}
		if _, err := time.Parse(time.RFC3339, s); err != nil {
			t.Fatalf("%s = %q not RFC3339: %v", key, s, err)
		}
	}
	v, ok := resp["dissolved_at"]
	if !ok {
		t.Fatalf("dissolved_at missing: %v", resp)
	}
	if !dissolved && v != nil {
		t.Fatalf("dissolved_at = %v, want null for active group", v)
	}
}

func TestHTTPUnauthorized(t *testing.T) {
	f := newHTTPFixture(t)

	// 无 token
	rec := f.do(t, "GET", "/groups", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: code = %d, want 401", rec.Code)
	}
	decodeErr(t, rec)

	// 错 token
	rec = f.do(t, "GET", "/groups", "not-a-jwt", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad token: code = %d, want 401", rec.Code)
	}

	// 错误密钥签发的 token
	forged, err := auth.IssueAccessToken("alice", []byte("wrong-secret"), time.Hour)
	if err != nil {
		t.Fatalf("issue forged: %v", err)
	}
	rec = f.do(t, "GET", "/groups", forged, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("forged token: code = %d, want 401", rec.Code)
	}

	// 过期 token
	expired, err := auth.IssueAccessToken("alice", testSecret, -time.Minute)
	if err != nil {
		t.Fatalf("issue expired: %v", err)
	}
	rec = f.do(t, "GET", "/groups", expired, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expired token: code = %d, want 401", rec.Code)
	}
}

func TestHTTPCreateGroup(t *testing.T) {
	f := newHTTPFixture(t)

	rec := f.do(t, "POST", "/groups", f.tokens["alice"], map[string]any{"name": "team", "members": []string{"bob"}})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create: code = %d, body = %s, want 201", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	id, _ := resp["id"].(string)
	if len(id) != 16 {
		t.Fatalf("id = %q, want 16 hex chars", id)
	}
	if resp["name"] != "team" || resp["owner_uid"] != "alice" {
		t.Fatalf("resp = %v, want name=team owner_uid=alice", resp)
	}
	if status, ok := resp["status"].(float64); !ok || status != 0 {
		t.Fatalf("status = %v, want 0 (active)", resp["status"])
	}
	assertGroupTimeFields(t, resp, false)

	// GET 详情同样含三个时间字段
	rec = f.do(t, "GET", "/groups/"+id, f.tokens["alice"], nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get: code = %d, want 200", rec.Code)
	}
	var detail map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode detail: %v", err)
	}
	assertGroupTimeFields(t, detail, false)

	// 非法名称 / 非法 body → 400
	rec = f.do(t, "POST", "/groups", f.tokens["alice"], map[string]any{"name": "   "})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("blank name: code = %d, want 400", rec.Code)
	}
	req := httptest.NewRequest("POST", "/groups", strings.NewReader("{bad json"))
	req.Header.Set("Authorization", "Bearer "+f.tokens["alice"])
	rec = httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad json: code = %d, want 400", rec.Code)
	}
}

func TestHTTPCreateGroupBodyValidation(t *testing.T) {
	const body = `{"name":"team"}`
	const bodyLimit = 64 << 10
	tests := []struct {
		name string
		body string
		want int
	}{
		{"single document at limit", body + strings.Repeat(" ", bodyLimit-len(body)), http.StatusCreated},
		{"trailing invalid JSON", body + " unexpected", http.StatusBadRequest},
		{"multiple documents", body + " {}", http.StatusBadRequest},
		{"body over limit", body + strings.Repeat(" ", bodyLimit-len(body)+1), http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newHTTPFixture(t)
			req := httptest.NewRequest(http.MethodPost, "/groups", strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+f.tokens["alice"])
			rec := httptest.NewRecorder()
			f.handler.ServeHTTP(rec, req)

			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d, body = %s", rec.Code, tt.want, rec.Body)
			}
			if tt.want == http.StatusBadRequest {
				if code := decodeErr(t, rec); code != "invalid_body" {
					t.Fatalf("error = %q, want invalid_body", code)
				}
			}
		})
	}
}

func TestHTTPInviteAddedCount(t *testing.T) {
	f := newHTTPFixture(t)
	id := f.createGroup(t, []string{"bob"})

	// bob 已在群，carol 新增：added = 1
	rec := f.do(t, "POST", "/groups/"+id+"/members", f.tokens["alice"], map[string]any{"uids": []string{"bob", "carol"}})
	if rec.Code != http.StatusOK {
		t.Fatalf("invite: code = %d, body = %s, want 200", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if added, ok := resp["added"].(float64); !ok || added != 1 {
		t.Fatalf("added = %v, want 1", resp["added"])
	}

	// 用户不存在 → 404
	rec = f.do(t, "POST", "/groups/"+id+"/members", f.tokens["alice"], map[string]any{"uids": []string{"ghost"}})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("invite ghost: code = %d, want 404", rec.Code)
	}
}

func TestHTTPForbiddenForNonOwner(t *testing.T) {
	f := newHTTPFixture(t)
	id := f.createGroup(t, []string{"bob", "carol"})

	bob := f.tokens["bob"]
	cases := []struct {
		method, path string
		body         any
	}{
		{"PATCH", "/groups/" + id, map[string]any{"name": "hacked"}},
		{"POST", "/groups/" + id + "/members", map[string]any{"uids": []string{"carol"}}},
		{"DELETE", "/groups/" + id + "/members/carol", nil},
		{"POST", "/groups/" + id + "/disband", nil},
	}
	for _, c := range cases {
		rec := f.do(t, c.method, c.path, bob, c.body)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s as non-owner: code = %d, want 403", c.method, c.path, rec.Code)
		}
		decodeErr(t, rec)
	}
}

func TestHTTPOwnerCannotLeave(t *testing.T) {
	f := newHTTPFixture(t)
	id := f.createGroup(t, []string{"bob"})

	rec := f.do(t, "POST", "/groups/"+id+"/leave", f.tokens["alice"], nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("owner leave: code = %d, want 403", rec.Code)
	}
	decodeErr(t, rec)

	// owner 也不能踢自己
	rec = f.do(t, "DELETE", "/groups/"+id+"/members/alice", f.tokens["alice"], nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("owner kick self: code = %d, want 403", rec.Code)
	}
}

func TestHTTPDissolvedManagementConflict(t *testing.T) {
	f := newHTTPFixture(t)
	id := f.createGroup(t, []string{"bob"})

	rec := f.do(t, "POST", "/groups/"+id+"/disband", f.tokens["alice"], nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("disband: code = %d, want 204", rec.Code)
	}

	cases := []struct {
		method, path, token string
		body                any
	}{
		{"PATCH", "/groups/" + id, f.tokens["alice"], map[string]any{"name": "x"}},
		{"POST", "/groups/" + id + "/members", f.tokens["alice"], map[string]any{"uids": []string{"carol"}}},
		{"DELETE", "/groups/" + id + "/members/bob", f.tokens["alice"], nil},
		{"POST", "/groups/" + id + "/leave", f.tokens["bob"], nil},
		{"POST", "/groups/" + id + "/disband", f.tokens["alice"], nil},
	}
	for _, c := range cases {
		rec := f.do(t, c.method, c.path, c.token, c.body)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s %s dissolved: code = %d, want 409", c.method, c.path, rec.Code)
		}
		decodeErr(t, rec)
	}

	// 解散只读：成员仍可查看群与成员；dissolved_at 非 null
	rec = f.do(t, "GET", "/groups/"+id, f.tokens["bob"], nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get dissolved: code = %d, want 200", rec.Code)
	}
	var detail map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode dissolved detail: %v", err)
	}
	if status, ok := detail["status"].(float64); !ok || status != 1 {
		t.Fatalf("dissolved status = %v, want 1", detail["status"])
	}
	assertGroupTimeFields(t, detail, true)
	rec = f.do(t, "GET", "/groups/"+id+"/members", f.tokens["bob"], nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("members dissolved: code = %d, want 200", rec.Code)
	}
}

func TestHTTPNonMemberGetNotFound(t *testing.T) {
	f := newHTTPFixture(t)
	id := f.createGroup(t, []string{"bob"})

	rec := f.do(t, "GET", "/groups/"+id, f.tokens["carol"], nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("non-member get: code = %d, want 404", rec.Code)
	}
	decodeErr(t, rec)

	rec = f.do(t, "GET", "/groups/"+id+"/members", f.tokens["carol"], nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("non-member members: code = %d, want 404", rec.Code)
	}

	rec = f.do(t, "GET", "/groups/ffffffffffffffff", f.tokens["carol"], nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing group get: code = %d, want 404", rec.Code)
	}
}

func TestHTTPKickAndLeave(t *testing.T) {
	f := newHTTPFixture(t)
	id := f.createGroup(t, []string{"bob", "carol"})

	// owner 踢 carol → 204，carol 随后 Get 404
	rec := f.do(t, "DELETE", "/groups/"+id+"/members/carol", f.tokens["alice"], nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("kick: code = %d, body = %s, want 204", rec.Code, rec.Body.String())
	}
	rec = f.do(t, "GET", "/groups/"+id, f.tokens["carol"], nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("kicked get: code = %d, want 404", rec.Code)
	}

	// bob 主动退群 → 204，随后 Get 404
	rec = f.do(t, "POST", "/groups/"+id+"/leave", f.tokens["bob"], nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("leave: code = %d, body = %s, want 204", rec.Code, rec.Body.String())
	}
	rec = f.do(t, "GET", "/groups/"+id, f.tokens["bob"], nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("left get: code = %d, want 404", rec.Code)
	}

	// 只剩 owner
	rec = f.do(t, "GET", "/groups/"+id+"/members", f.tokens["alice"], nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("members: code = %d, want 200", rec.Code)
	}
	var resp map[string][]string
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode members: %v", err)
	}
	if strings.Join(resp["members"], ",") != "alice" {
		t.Fatalf("members = %v, want [alice]", resp["members"])
	}
}
