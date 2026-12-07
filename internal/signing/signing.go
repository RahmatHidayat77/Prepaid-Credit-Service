// Package signing implements the HMAC-SHA256 request signature.
//
//	signature = HEX(HMAC_SHA256(secret, METHOD "\n" PATH "\n" TIMESTAMP "\n" HEX(SHA256(body))))
package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"
)

// MaxSkew is the allowed distance between X-Timestamp and the server clock.
const MaxSkew = 5 * time.Minute

var (
	ErrMissing   = errors.New("missing signature headers")
	ErrMalformed = errors.New("malformed signature headers")
	ErrExpired   = errors.New("timestamp outside the allowed window")
	ErrMismatch  = errors.New("signature mismatch")
)

func stringToSign(method, path, timestamp string, body []byte) string {
	sum := sha256.Sum256(body) // sha256 of an empty body is the well-known e3b0c442... digest
	return method + "\n" + path + "\n" + timestamp + "\n" + hex.EncodeToString(sum[:])
}

// Sign returns the lowercase hex signature for the given request parts.
func Sign(secret []byte, method, path, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(stringToSign(method, path, timestamp, body)))
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks the headers against the request. path must not include the query string.
func Verify(secret []byte, now time.Time, method, path, tsHeader, sigHeader string, body []byte) error {
	if tsHeader == "" || sigHeader == "" {
		return ErrMissing
	}
	if len(tsHeader) > 12 || !allDigits(tsHeader) {
		return ErrMalformed
	}
	ts, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil {
		return ErrMalformed
	}
	if len(sigHeader) != sha256.Size*2 || !isLowerHex(sigHeader) {
		return ErrMalformed
	}
	skew := now.Sub(time.Unix(ts, 0))
	if skew < 0 {
		skew = -skew
	}
	if skew > MaxSkew {
		return ErrExpired
	}
	got, err := hex.DecodeString(sigHeader)
	if err != nil {
		return ErrMalformed
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(stringToSign(method, path, tsHeader, body)))
	if !hmac.Equal(got, mac.Sum(nil)) { // constant-time
		return ErrMismatch
	}
	return nil
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
