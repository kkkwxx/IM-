package main

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/protocol"
)

const maxPendingSends = 256

type pendingSends struct {
	dir string
}

func outboxEnvironment(gateway, logicHTTP string, tokenOnly, explicitHTTP bool) string {
	endpoint := logicHTTP
	if tokenOnly && !explicitHTTP && gateway != defaultGateway {
		// The token override bypasses Logic HTTP. A custom gateway could belong to
		// any deployment unless the caller also supplied its shared Logic URL.
		endpoint = gateway
	}
	endpoint = strings.TrimRight(endpoint, "/")
	u, err := url.Parse(endpoint)
	if err != nil {
		return endpoint
	}
	u.Host = strings.ToLower(u.Host)
	switch u.Scheme {
	case "http", "ws":
		u.Host = strings.TrimSuffix(u.Host, ":80")
	case "https", "wss":
		u.Host = strings.TrimSuffix(u.Host, ":443")
	}
	return u.String()
}

func (c *cache) outbox(user, convID string) pendingSends {
	// Hash the exact UID too: case-insensitive filesystems may share a history directory.
	scope := fmt.Sprintf("%q %q %q", c.environment, user, convID)
	return pendingSends{dir: filepath.Join(c.dir, ".outbox", cacheKey(scope))}
}

func pendingFilename(id string) string {
	return cacheKey(id) + ".pb"
}

func (p pendingSends) read(name string) (*imv1.Envelope, error) {
	data, err := os.ReadFile(filepath.Join(p.dir, name))
	if os.IsNotExist(err) {
		return nil, nil // another process may have just confirmed it
	}
	if err != nil {
		return nil, err
	}
	var env imv1.Envelope
	if err := proto.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("decode %s: %w", name, err)
	}
	if env.MsgId == "" || name != pendingFilename(env.MsgId) {
		return nil, fmt.Errorf("invalid pending message ID in %s", name)
	}
	return &env, nil
}

func (p pendingSends) get(id string) (*imv1.Envelope, error) {
	return p.read(pendingFilename(id))
}

func (p pendingSends) names() ([]string, error) {
	entries, err := os.ReadDir(p.dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".pb") {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

func (p pendingSends) printPending(w io.Writer) error {
	names, err := p.names()
	if err != nil {
		return err
	}
	var pending []*imv1.Envelope
	for _, name := range names {
		env, err := p.read(name)
		if err != nil {
			return err
		}
		if env != nil {
			pending = append(pending, env)
		}
	}
	sort.SliceStable(pending, func(i, j int) bool { return pending[i].TimestampMs < pending[j].TimestampMs })
	for _, env := range pending {
		if _, err := fmt.Fprintf(w, "[send] 待确认 msg_id=%s 正文=%q，重试用 /retry %s\n", env.MsgId, env.Content, env.MsgId); err != nil {
			return err
		}
	}
	return nil
}

func (p pendingSends) add(env *imv1.Envelope) error {
	if err := os.MkdirAll(p.dir, 0o700); err != nil {
		return err
	}
	names, err := p.names()
	if err != nil {
		return err
	}
	if len(names) >= maxPendingSends {
		return fmt.Errorf("待确认消息已满，请先重试已有消息")
	}
	data, err := proto.Marshal(env)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(p.dir, ".writing-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(data); err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	// Publish a complete, immutable envelope. Link fails if another writer owns this ID.
	return os.Link(tmp.Name(), filepath.Join(p.dir, pendingFilename(env.MsgId)))
}

func (p pendingSends) remove(id string) error {
	err := os.Remove(filepath.Join(p.dir, pendingFilename(id)))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (s *session) confirmSend(env *imv1.Envelope) {
	if env.GetSeq() == 0 || env.MsgId == "" || env.Type != imv1.MsgType_MSG_TYPE_TEXT ||
		env.From != s.user || !s.matchesConversation(env) {
		return
	}
	sent, err := s.outbound.get(env.MsgId)
	if err != nil {
		fmt.Fprintln(os.Stderr, "[send] 读取待确认消息失败:", err)
		return
	}
	if sent == nil || sent.From != env.From || sent.To != env.To || sent.Content != env.Content {
		return
	}
	if err := s.outbound.remove(env.MsgId); err != nil {
		fmt.Fprintln(os.Stderr, "[send] 清理待确认消息失败:", err)
	}
	fmt.Printf("\n[send] 已落库 msg_id=%s seq=%d\n> ", env.MsgId, env.Seq)
}

func (s *session) sendInput(line string) {
	id, retry := strings.CutPrefix(line, "/retry ")
	if line == "/retry" {
		fmt.Fprintln(os.Stderr, "[send] 用法 /retry <msg_id>")
		return
	}
	var env *imv1.Envelope
	if retry {
		var err error
		env, err = s.outbound.get(strings.TrimSpace(id))
		if err != nil {
			fmt.Fprintln(os.Stderr, "[send] 读取待确认消息失败:", err)
			return
		}
		if env == nil || env.From != s.user || env.To != s.peer || !s.matchesConversation(env) {
			fmt.Fprintln(os.Stderr, "[send] 当前会话没有这条待确认消息")
			return
		}
	} else {
		if utf8.RuneCountInString(line) > protocol.MaxMessageRunes {
			fmt.Fprintln(os.Stderr, "[send] 消息长度超过 4096 字符")
			return
		}
		env = &imv1.Envelope{
			MsgId: newID(), Type: imv1.MsgType_MSG_TYPE_TEXT,
			From: s.user, To: s.peer, Content: line, TimestampMs: time.Now().UnixMilli(),
			Direct: !strings.HasPrefix(s.convID, "g:"),
		}
		if err := s.outbound.add(env); err != nil {
			fmt.Fprintln(os.Stderr, "[send] 保存待确认消息失败，消息未发送:", err)
			return
		}
	}
	if !s.trySend(&imv1.Frame{Payload: &imv1.Frame_Message{Message: env}}) {
		fmt.Fprintf(os.Stderr, "[send] 消息未入队，已保留，可用 /retry %s 重试\n", env.MsgId)
		return
	}
	fmt.Printf("\n[send] 待确认 msg_id=%s，重试用 /retry %s\n> ", env.MsgId, env.MsgId)
}
