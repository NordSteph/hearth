// Command signtool строит манифест обновления для GitHub Releases
// (фаза 5, §5.6 дизайн-дока): sha256 бинарника + опциональная ed25519-подпись.
//
// Запуск:
//
//	go run ./tools/signtool -bin hearthd.exe -version 1.0.0 -url <URL> [-key <hex-seed>] [-out manifest.json]
//
// Без -key подпись пуста — self-update на стороне демона выключен by design
// (internal/update: PublicKey пуст → ErrDisabled). С -key в stdout печатается
// публичный ключ (hex) — его встраивают в бинарник на сборке.
package main

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/NordSteph/hearth/internal/update"
)

func main() {
	binPath := flag.String("bin", "", "path to the release binary")
	version := flag.String("version", "", "release version (e.g. 1.0.0)")
	url := flag.String("url", "", "download URL of the binary (for the manifest)")
	keyPath := flag.String("key", "", "path to a file with the hex ed25519 private key seed; empty = unsigned manifest")
	out := flag.String("out", "", "path to write manifest.json; empty = stdout")
	flag.Parse()

	if *binPath == "" || *version == "" || *url == "" {
		fmt.Fprintln(os.Stderr, "usage: signtool -bin <path> -version <v> -url <url> [-key <path>] [-out <path>]")
		os.Exit(2)
	}
	bin, err := os.ReadFile(*binPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read binary: %v\n", err)
		os.Exit(1)
	}
	privHex := ""
	if *keyPath != "" {
		data, err := os.ReadFile(*keyPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "read key: %v\n", err)
			os.Exit(1)
		}
		privHex = strings.TrimSpace(string(data))
	}
	m, err := buildManifest(bin, *version, *url, privHex)
	if err != nil {
		fmt.Fprintf(os.Stderr, "manifest: %v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode: %v\n", err)
		os.Exit(1)
	}
	if *out != "" {
		if err := os.WriteFile(*out, data, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write %s: %v\n", *out, err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "manifest written to %s\n", *out)
	} else {
		fmt.Println(string(data))
	}
	if privHex != "" {
		pubHex, err := derivePublicKey(privHex)
		if err != nil {
			fmt.Fprintf(os.Stderr, "derive public key: %v\n", err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "public key (embed at build time): %s\n", pubHex)
	}
}

// buildManifest собирает манифест: sha256 бинарника обязателен, подпись —
// опциональна (пустой privKeyHex → unsigned manifest).
func buildManifest(bin []byte, version, downloadURL, privKeyHex string) (update.Manifest, error) {
	if version == "" {
		return update.Manifest{}, errors.New("version required")
	}
	if downloadURL == "" {
		return update.Manifest{}, errors.New("url required")
	}
	sum := sha256.Sum256(bin)
	m := update.Manifest{
		Version: version,
		URL:     downloadURL,
		SHA256:  hex.EncodeToString(sum[:]),
	}
	privKeyHex = strings.TrimSpace(privKeyHex)
	if privKeyHex == "" {
		return m, nil
	}
	priv, err := privateKeyFromHex(privKeyHex)
	if err != nil {
		return update.Manifest{}, err
	}
	sig := ed25519.Sign(priv, bin)
	m.Signature = base64.StdEncoding.EncodeToString(sig)
	return m, nil
}

// derivePublicKey возвращает hex публичного ключа по hex-сида приватного.
func derivePublicKey(privKeyHex string) (string, error) {
	priv, err := privateKeyFromHex(privKeyHex)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(priv.Public().(ed25519.PublicKey)), nil
}

// privateKeyFromHex декодирует hex-сид (32 байта) в ed25519-приватный ключ.
func privateKeyFromHex(privKeyHex string) (ed25519.PrivateKey, error) {
	seed, err := hex.DecodeString(strings.TrimSpace(privKeyHex))
	if err != nil {
		return nil, fmt.Errorf("private key must be hex: %w", err)
	}
	if len(seed) != 32 {
		return nil, fmt.Errorf("private key seed must be 32 bytes, got %d", len(seed))
	}
	// NewKeyFromSeed паникует только при неверной длине сида — она проверена выше.
	priv := ed25519.NewKeyFromSeed(seed)
	return priv, nil
}

// writeManifestFile пишет манифест JSON в файл (используется тестами и
// может использоваться обёртками сборки).
func writeManifestFile(path string, m update.Manifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
