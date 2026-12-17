//go:build release

/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Run after a GoReleaser snapshot. The targets below are the v0.3.0
// distribution contract, independent of GoReleaser's default target list.
func TestReleaseArchives(t *testing.T) {
	dir := os.Getenv("LOADHOUND_TEST_DIST")
	if dir == "" {
		dir = "dist"
	}
	manifests, err := filepath.Glob(filepath.Join(dir, "loadhound_*_checksums.txt"))
	require.NoError(t, err)
	require.Len(t, manifests, 1)
	metadata, err := os.ReadFile(filepath.Join(dir, "metadata.json"))
	require.NoError(t, err)
	var meta struct{ Tag, Version string }
	require.NoError(t, json.Unmarshal(metadata, &meta))
	require.Equal(t, version, meta.Tag)
	require.True(t, strings.HasPrefix(meta.Version, strings.TrimPrefix(version, "v")+"-SNAPSHOT-"))
	require.Equal(t, "loadhound_"+meta.Version+"_checksums.txt", filepath.Base(manifests[0]))
	data, err := os.ReadFile(filepath.Clean(manifests[0]))
	require.NoError(t, err)

	var expected []string
	for _, target := range []struct{ os, arch, label string }{
		{"linux", "amd64", "Linux_x86_64"}, {"linux", "arm64", "Linux_arm64"}, {"linux", "386", "Linux_i386"},
		{"windows", "amd64", "Windows_x86_64"}, {"windows", "arm64", "Windows_arm64"}, {"windows", "386", "Windows_i386"},
		{"darwin", "amd64", "Darwin_x86_64"}, {"darwin", "arm64", "Darwin_arm64"},
	} {
		t.Run(target.label, func(t *testing.T) {
			ext, exe := ".tar.gz", "loadhound"
			if target.os == "windows" {
				ext, exe = ".zip", "loadhound.exe"
			}
			name := "loadhound_" + target.label + ext
			archive, err := os.ReadFile(filepath.Join(dir, name))
			require.NoError(t, err)
			expected = append(expected, fmt.Sprintf("%x  %s", sha256.Sum256(archive), name))
			files := archiveContents(t, archive, ext)
			require.Len(t, files, 7)
			for _, path := range []string{"LICENSE", "README.md", "simple-test-example.toml", "examples/postgres.toml", "examples/mysql.toml", "examples/report.json"} {
				src, err := os.ReadFile(filepath.Clean(path))
				require.NoError(t, err)
				require.Equal(t, src, files[path], path)
			}

			// Inspect the binary itself, including targets we cannot run on this host.
			info, err := buildinfo.Read(bytes.NewReader(files[exe]))
			require.NoError(t, err)
			settings := map[string]string{}
			for _, setting := range info.Settings {
				settings[setting.Key] = setting.Value
			}
			require.Equal(t, target.os, settings["GOOS"])
			require.Equal(t, target.arch, settings["GOARCH"])
			require.Equal(t, "0", settings["CGO_ENABLED"])
		})
	}
	require.ElementsMatch(t, expected, strings.Split(strings.TrimSpace(string(data)), "\n"))
}

func archiveContents(t *testing.T, data []byte, ext string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte)
	read := func(name string, r io.Reader) {
		t.Helper()
		require.NotContains(t, files, name)
		content, err := io.ReadAll(io.LimitReader(r, 32<<20))
		require.NoError(t, err)
		files[name] = content
	}
	if ext == ".zip" {
		z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		require.NoError(t, err)
		for _, file := range z.File {
			f, err := file.Open()
			require.NoError(t, err)
			read(file.Name, f)
			require.NoError(t, f.Close())
		}
		return files
	}

	gz, err := gzip.NewReader(bytes.NewReader(data))
	require.NoError(t, err)
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.True(t, h.FileInfo().Mode().IsRegular())
		if h.Name == "loadhound" {
			require.NotZero(t, h.Mode&0111)
		}
		read(h.Name, tr)
	}
	require.NoError(t, gz.Close())
	return files
}
