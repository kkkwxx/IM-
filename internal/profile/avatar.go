package profile

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"image"
	"image/draw"
	_ "image/jpeg"
	"image/png"
	"io"
	"net/http"
	"strconv"
)

const (
	maxAvatarBytes = 2 << 20
	maxAvatarSide  = 512
	maxInputSide   = 4096
	maxInputPixels = 4 << 20
	avatarKeyBytes = 16
)

func (h *handlers) putAvatar(w http.ResponseWriter, r *http.Request, uid string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxAvatarBytes)
	raw, err := io.ReadAll(r.Body)
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "avatar_too_large")
		return
	case err != nil:
		writeError(w, http.StatusBadRequest, "invalid_avatar")
		return
	}
	img := decodeAvatar(raw)
	if img == nil {
		writeError(w, http.StatusBadRequest, "invalid_avatar")
		return
	}
	var data bytes.Buffer
	if err := png.Encode(&data, img); err != nil {
		writeInternalError(w, err)
		return
	}
	var key [avatarKeyBytes]byte
	rand.Read(key[:])
	p, err := h.store.SetAvatar(r.Context(), uid, hex.EncodeToString(key[:]), data.Bytes())
	writeProfile(w, p, err)
}

func (h *handlers) deleteAvatar(w http.ResponseWriter, r *http.Request, uid string) {
	p, err := h.store.SetAvatar(r.Context(), uid, "", nil)
	writeProfile(w, p, err)
}

func (h *handlers) getAvatar(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if !validAvatarKey(key) {
		http.NotFound(w, r)
		return
	}
	data, err := h.store.GetAvatar(r.Context(), key)
	if err != nil {
		writeInternalError(w, err)
		return
	}
	if len(data) == 0 {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "image/png")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "public, max-age=3600, immutable")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func validAvatarKey(key string) bool {
	if len(key) != hex.EncodedLen(avatarKeyBytes) {
		return false
	}
	for _, c := range key {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func decodeAvatar(raw []byte) image.Image {
	config, format, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil || (format != "png" && format != "jpeg") {
		return nil
	}
	// Bound decoded memory before reading any pixels from compressed input.
	w, h := config.Width, config.Height
	if w < 1 || h < 1 || w > maxInputSide || h > maxInputSide || w*h > maxInputPixels {
		return nil
	}
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil || src.Bounds().Size() != image.Pt(w, h) {
		return nil
	}
	longest := max(w, h)
	if longest <= maxAvatarSide {
		dst := image.NewNRGBA(image.Rect(0, 0, w, h))
		draw.Draw(dst, dst.Bounds(), src, src.Bounds().Min, draw.Src)
		return dst
	}
	outW := max(1, w*maxAvatarSide/longest)
	outH := max(1, h*maxAvatarSide/longest)
	dst := image.NewNRGBA(image.Rect(0, 0, outW, outH))
	origin := src.Bounds().Min
	for y := range outH {
		srcY := origin.Y + (2*y+1)*h/(2*outH)
		for x := range outW {
			srcX := origin.X + (2*x+1)*w/(2*outW)
			dst.Set(x, y, src.At(srcX, srcY))
		}
	}
	return dst
}
