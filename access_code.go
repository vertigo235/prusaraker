package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// accessCodeAlphabet is alphanumeric-only so the value clears the bind dialog's
// input validation and stays paste-friendly.
const accessCodeAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
const accessCodeLength = 16

type accessCodeFile map[string]storedAccessCode

type storedAccessCode struct {
	Code      string `json:"code"`
	CreatedAt string `json:"created_at"`
}

func generateAccessCode() (string, error) {
	// Rejection sampling: accept only bytes that divide evenly into the
	// alphabet (62 chars -> accept 0..248), so no symbol is favored.
	out := make([]byte, 0, accessCodeLength)
	for len(out) < accessCodeLength {
		var b [1]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", fmt.Errorf("generate access code: %w", err)
		}
		if b[0] >= 248 {
			continue
		}
		out = append(out, accessCodeAlphabet[int(b[0])%len(accessCodeAlphabet)])
	}
	return string(out), nil
}

func (m *module) accessCodesPath() string {
	return filepath.Join(m.dataDir(), "access_codes.json")
}

func (m *module) loadAccessCodes() (accessCodeFile, error) {
	data, err := os.ReadFile(m.accessCodesPath())
	if errors.Is(err, os.ErrNotExist) {
		return accessCodeFile{}, nil
	}
	if err != nil {
		return nil, err
	}
	var codes accessCodeFile
	if err := json.Unmarshal(data, &codes); err != nil {
		return nil, fmt.Errorf("parse access codes: %w", err)
	}
	if codes == nil {
		codes = accessCodeFile{}
	}
	return codes, nil
}

func (m *module) saveAccessCodes(codes accessCodeFile) error {
	data, err := json.MarshalIndent(codes, "", "  ")
	if err != nil {
		return err
	}
	dir := m.dataDir()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".access_codes-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	return os.Rename(tmpName, m.accessCodesPath())
}

// accessCodeFor returns the current code for printerID, generating and
// persisting one if none exists yet.
func (m *module) accessCodeFor(printerID string) (string, error) {
	m.accessCodeMu.Lock()
	defer m.accessCodeMu.Unlock()

	codes, err := m.loadAccessCodes()
	if err != nil {
		return "", err
	}
	if stored, ok := codes[printerID]; ok && stored.Code != "" {
		return stored.Code, nil
	}

	code, err := generateAccessCode()
	if err != nil {
		return "", err
	}
	codes[printerID] = storedAccessCode{Code: code, CreatedAt: time.Now().UTC().Format(time.RFC3339)}
	if err := m.saveAccessCodes(codes); err != nil {
		return "", err
	}
	return code, nil
}

// rotateAccessCode generates a fresh code, replacing the previous one.
func (m *module) rotateAccessCode(printerID string) (string, error) {
	m.accessCodeMu.Lock()
	defer m.accessCodeMu.Unlock()

	codes, err := m.loadAccessCodes()
	if err != nil {
		return "", err
	}
	code, err := generateAccessCode()
	if err != nil {
		return "", err
	}
	codes[printerID] = storedAccessCode{Code: code, CreatedAt: time.Now().UTC().Format(time.RFC3339)}
	if err := m.saveAccessCodes(codes); err != nil {
		return "", err
	}
	return code, nil
}
