// Package auth weryfikuje tokeny JWT (HS256) wydawane przez aplikację Next.js.
// Celowo bez zewnętrznych bibliotek: HS256 to HMAC-SHA256 nad "header.payload".
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var (
	ErrMalformed = errors.New("token: zły format")
	ErrSignature = errors.New("token: zły podpis")
	ErrExpired   = errors.New("token: wygasł")
	ErrClaims    = errors.New("token: brak wymaganych pól")
)

// Claims — tożsamość z tokenu. Organizacja i użytkownik ZAWSZE pochodzą z tokenu.
type Claims struct {
	UserID string
	OrgID  string
	Role   string
}

type Verifier struct {
	secret []byte
	issuer string
	now    func() time.Time
	leeway time.Duration
}

func NewVerifier(secret []byte, issuer string) *Verifier {
	return &Verifier{secret: secret, issuer: issuer, now: time.Now, leeway: 30 * time.Second}
}

// Nazwy pól w tokenie — dopasuj do tego, co wkładasz do JWT w Next.js.
var (
	userKeys = []string{"sub", "userId", "uid", "id"}
	orgKeys  = []string{"orgId", "organizationId", "org"}
	roleKeys = []string{"role"}
)

func (v *Verifier) Verify(token string) (Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Claims{}, ErrMalformed
	}

	var header struct {
		Alg string `json:"alg"`
	}
	if err := decodeSegment(parts[0], &header); err != nil {
		return Claims{}, ErrMalformed
	}
	// Tylko HS256 — chroni przed atakiem "alg: none".
	if header.Alg != "HS256" {
		return Claims{}, fmt.Errorf("%w: nieobsługiwany alg %q", ErrMalformed, header.Alg)
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Claims{}, ErrMalformed
	}
	mac := hmac.New(sha256.New, v.secret)
	mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(sig, mac.Sum(nil)) { // porównanie w stałym czasie
		return Claims{}, ErrSignature
	}

	var payload map[string]any
	if err := decodeSegment(parts[1], &payload); err != nil {
		return Claims{}, ErrMalformed
	}

	now := v.now()
	exp, ok := number(payload["exp"])
	if !ok {
		return Claims{}, ErrClaims
	}
	if now.After(time.Unix(int64(exp), 0).Add(v.leeway)) {
		return Claims{}, ErrExpired
	}
	if nbf, ok := number(payload["nbf"]); ok && now.Add(v.leeway).Before(time.Unix(int64(nbf), 0)) {
		return Claims{}, ErrExpired
	}
	if v.issuer != "" && payload["iss"] != v.issuer {
		return Claims{}, ErrClaims
	}

	c := Claims{
		UserID: first(payload, userKeys),
		OrgID:  first(payload, orgKeys),
		Role:   first(payload, roleKeys),
	}
	if c.UserID == "" || c.OrgID == "" {
		return Claims{}, ErrClaims
	}
	return c, nil
}

func decodeSegment(seg string, dst any) error {
	b, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func number(v any) (float64, bool) {
	f, ok := v.(float64)
	return f, ok
}

// first zwraca pierwsze niepuste pole; liczby (id z Prismy jako Int) zamienia na tekst.
func first(m map[string]any, keys []string) string {
	for _, k := range keys {
		switch v := m[k].(type) {
		case string:
			if v != "" {
				return v
			}
		case float64:
			return strconv.FormatInt(int64(v), 10)
		}
	}
	return ""
}

// BearerToken wyciąga token z nagłówka "Authorization: Bearer ...".
func BearerToken(header string) string {
	const p = "Bearer "
	if len(header) > len(p) && strings.EqualFold(header[:len(p)], p) {
		return strings.TrimSpace(header[len(p):])
	}
	return ""
}

// Sign tworzy token HS256 — do testów i narzędzia devtoken.
func Sign(secret []byte, claims map[string]any) (string, error) {
	h, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT"})
	p, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	unsigned := base64.RawURLEncoding.EncodeToString(h) + "." + base64.RawURLEncoding.EncodeToString(p)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(unsigned))
	return unsigned + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}
