package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDemandDirectory(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "inputs")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	inside := filepath.Join(dir, "data.json")
	outside := filepath.Join(base, "other.json")
	for _, path := range []string{inside, outside} {
		if err := os.WriteFile(path, []byte("[]"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if data, err := readDemand(dir, inside); err != nil || string(data) != "[]" {
		t.Fatalf("local file: %s %v", data, err)
	}
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{outside, link, dir + "/../other.json"} {
		if _, err := readDemand(dir, path); err == nil {
			t.Errorf("accepted %s", path)
		}
	}
}
