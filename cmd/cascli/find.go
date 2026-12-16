package main

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/m-szalik/cas-storage/cas"
)

// The object table has fixed-width columns, so it is printed as the pages
// come.
const objectRow = "%-64s  %10s  %10s  %-10s  %-4s  %-20s  %s\n"

func printObjectHeader(w io.Writer) error {
	_, err := fmt.Fprintf(w, objectRow, "HASH", "SIZE", "STORED", "STORAGE", "GZIP", "LAST PUT", "LABELS")
	return err
}

func printObject(w io.Writer, e cas.ObjectEntry) error {
	gz := "no"
	if e.Gzip {
		gz = "yes"
	}
	labels := make([]string, 0, len(e.Labels))
	for _, k := range sortedKeys(e.Labels) {
		labels = append(labels, k+"="+e.Labels[k])
	}
	storage := e.Storage // inline, or the backend of a file
	if e.Backend != "" {
		storage = e.Backend
	}
	if e.Fallback {
		storage += "!"
	}
	for _, m := range e.Mirrors {
		storage += "+" + m
	}
	_, err := fmt.Fprintf(w, objectRow, e.Hash, humanBytes(e.Size), humanBytes(e.StoredSize), storage, gz,
		e.LastPut.UTC().Format(time.RFC3339), strings.Join(labels, ","))
	return err
}
