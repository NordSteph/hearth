// Package openclaw реализует клиентский handshake OpenClaw gateway
// (ws://127.0.0.1:18789): device identity на Ed25519, подпись v3 и
// connect-рукопожатие. Пакет использует только stdlib и
// gorilla/websocket.
//
// Секреты (приватный ключ, gateway-токены, deviceToken) нигде не
// логируются и не попадают в тексты ошибок; приватный ключ хранится
// в файле с правами 0600 и не возвращается из публичных API пакета,
// кроме Generate/LoadOrCreate (нужны для подписи).
package openclaw

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

const (
	// ClientID — идентификатор клиента gateway по брифу Task 3.
	ClientID = "gateway-client"
	// ClientVersion — версия клиента для connect.params.client.
	ClientVersion = "0.1.0"
	// ClientMode — режим клиента (backend).
	ClientMode = "backend"
	// Platform — platform/deviceFamily (lowercase, как требует протокол).
	Platform = "windows"
	// MinProtocol / MaxProtocol — диапазон wire protocol v3–4.
	MinProtocol = 3
	MaxProtocol = 4
)

// DeviceIDHexFromRaw возвращает deviceId как lowercase hex от
// sha256(raw public key) — протокольное определение
// deriveDeviceIdFromPublicKey (openclaw@8a0425a4, src/infra/device-identity.ts).
func DeviceIDHexFromRaw(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// DeviceIdentity — ключевая пара устройства. Приватный ключ намеренно
// неэкспортируем: наружу отдаются только DeviceID и publicKey (base64url).
type DeviceIdentity struct {
	DeviceID  string // hex(sha256(raw pubkey)), lowercase
	PublicB64 string // base64.RawURLEncoding(raw 32 байт)
	priv      ed25519.PrivateKey
}

// GenerateIdentity создаёт новую пару Ed25519 в памяти (без записи на диск).
func GenerateIdentity() (*DeviceIdentity, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("openclaw: generate ed25519 key: %w", err)
	}
	return &DeviceIdentity{
		DeviceID:  DeviceIDHexFromRaw(pub),
		PublicB64: base64.RawURLEncoding.EncodeToString(pub),
		priv:      priv,
	}, nil
}

// identityFile — JSON-представление пары на диске.
type identityFile struct {
	PublicB64  string `json:"public_b64"`
	PrivateB64 string `json:"private_b64"`
}

// LoadOrCreateIdentity читает пару из path; если файла нет — создаёт новую
// пару и сохраняет её в файл с правами 0600. Существующий файл не
// перезаписывается: создание идёт через O_EXCL, при гонке с конкурентом
// чужая identity перечитывается, а не затирается. Ошибки парсинга не
// содержат содержимого ключа.
func LoadOrCreateIdentity(path string) (*DeviceIdentity, error) {
	data, err := os.ReadFile(path)
	if err == nil {
		return parseIdentityFile(path, data)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("openclaw: read identity file %s: %w", path, err)
	}

	id, err := GenerateIdentity()
	if err != nil {
		return nil, err
	}
	out, err := json.Marshal(identityFile{
		PublicB64:  id.PublicB64,
		PrivateB64: base64.RawURLEncoding.EncodeToString(id.priv),
	})
	if err != nil {
		return nil, fmt.Errorf("openclaw: encode identity: %w", err)
	}
	// O_EXCL: атомарные «проверить, что файла нет, и создать». Если
	// конкурент уже создал файл — не затираем его identity, а
	// перечитываем (короткие ретраи: запись конкурента может быть ещё
	// не завершена).
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		var lastErr error
		for i := 0; i < 5; i++ {
			time.Sleep(50 * time.Millisecond)
			data, rerr := os.ReadFile(path)
			if rerr != nil {
				lastErr = fmt.Errorf("openclaw: read identity file %s: %w", path, rerr)
				continue
			}
			idf, perr := parseIdentityFile(path, data)
			if perr == nil {
				return idf, nil
			}
			lastErr = perr // файл дописывается конкурентом — повтор
		}
		return nil, lastErr
	}
	if err != nil {
		return nil, fmt.Errorf("openclaw: create identity file %s: %w", path, err)
	}
	if _, werr := f.Write(out); werr != nil {
		f.Close()
		return nil, fmt.Errorf("openclaw: write identity file %s: %w", path, werr)
	}
	if cerr := f.Close(); cerr != nil {
		return nil, fmt.Errorf("openclaw: close identity file %s: %w", path, cerr)
	}
	return id, nil
}

// parseIdentityFile разбирает JSON-файл identity в DeviceIdentity.
func parseIdentityFile(path string, data []byte) (*DeviceIdentity, error) {
	var f identityFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("openclaw: parse identity file %s: %w", path, err)
	}
	privRaw, err := base64.RawURLEncoding.DecodeString(f.PrivateB64)
	if err != nil {
		return nil, fmt.Errorf("openclaw: decode private key from %s: %w", path, err)
	}
	if len(privRaw) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("openclaw: invalid private key size in %s", path)
	}
	priv := ed25519.PrivateKey(privRaw)
	pub := priv.Public().(ed25519.PublicKey)
	return &DeviceIdentity{
		DeviceID:  DeviceIDHexFromRaw(pub),
		PublicB64: base64.RawURLEncoding.EncodeToString(pub),
		priv:      priv,
	}, nil
}

// SignPayload подписывает payload приватным ключом устройства и возвращает
// подпись в base64.RawURLEncoding (без padding) — как требует протокол
// (signEd25519Payload, openclaw@8a0425a4).
func (d *DeviceIdentity) SignPayload(payload string) string {
	sig := ed25519.Sign(d.priv, []byte(payload))
	return base64.RawURLEncoding.EncodeToString(sig)
}

// PayloadParams — параметры для построения строки подписи v3.
type PayloadParams struct {
	DeviceID     string
	ClientID     string
	ClientMode   string
	Role         string
	Scopes       []string
	SignedAtMs   int64
	Token        string
	Nonce        string
	Platform     string
	DeviceFamily string
}

// BuildAuthPayloadV3 строит точную строку подписи v3 (join "|"):
//
//	v3|deviceId|clientId|clientMode|role|scopes.join(",")|signedAtMs|token|nonce|platform|deviceFamily
//
// (buildDeviceAuthPayloadV3, openclaw@8a0425a4, src/gateway-client/src/device-auth.ts).
// Scopes должны приходить уже нормализованными (см. NormalizeScopes).
func BuildAuthPayloadV3(p PayloadParams) string {
	return strings.Join([]string{
		"v3",
		p.DeviceID,
		p.ClientID,
		p.ClientMode,
		p.Role,
		strings.Join(p.Scopes, ","),
		fmt.Sprintf("%d", p.SignedAtMs),
		p.Token,
		p.Nonce,
		p.Platform,
		p.DeviceFamily,
	}, "|")
}

// NormalizeScopes нормализует набор scopes по протоколу:
// operator.write ⇒ добавить operator.read; operator.admin ⇒ добавить
// operator.read и operator.write; trim + lowercase; удаление дубликатов;
// сортировка лексикографически.
func NormalizeScopes(scopes []string) []string {
	seen := make(map[string]struct{}, len(scopes)+2)
	add := func(s string) {
		s = strings.ToLower(strings.TrimSpace(s))
		if s != "" {
			seen[s] = struct{}{}
		}
	}
	for _, s := range scopes {
		t := strings.ToLower(strings.TrimSpace(s))
		add(t)
		if t == "operator.write" {
			add("operator.read")
		}
		if t == "operator.admin" {
			add("operator.read")
			add("operator.write")
		}
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
