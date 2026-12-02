package protocol

// MaxWebSocketFrameBytes 是 WebSocket 二进制消息中完整 imv1.Frame 的 protobuf 字节数上限。
const MaxWebSocketFrameBytes = 64 << 10

const (
	MaxMessageIDRunes = 16
	MaxMessageRunes   = 4096
)
