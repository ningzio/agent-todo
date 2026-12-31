package result

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"strconv"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func TestTransfer(t *testing.T) {
	data := make([]byte, 358933)
	for i := range data {
		data[i] = byte(i*31 + i/251)
	}
	id := func() model.ID {
		v, e := model.NewID()
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	obj := Object{id(), id(), "v1", len(data), sha256.Sum256(data)}
	for start, want := range map[int]int{0: 30, 49140: 26} {
		t.Run(strconv.Itoa(start), func(t *testing.T) {
			prefix := data[:start]
			tr, e := Resume(obj, prefix, sha256.Sum256(prefix), 12288)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = Resume(obj, prefix, [32]byte{}, 12288); e == nil {
				t.Fatal("prefix")
			}
			pages, largest := 0, 0
			for tr.Offset() < len(data) {
				off := tr.Offset()
				end := min(off+12288, len(data))
				b := data[off:end]
				c := Chunk{obj, off, len(b), end, b, sha256.Sum256(b), end == len(data)}
				encoded, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				largest = max(largest, len(encoded))
				if pages == 3 {
					for i := range 8 {
						bad := c
						switch i {
						case 0:
							bad.Offset++
						case 1:
							bad.Bytes = b[:500]
						case 2:
							bad.Bytes = bytes.Clone(b)
							bad.Bytes[50] ^= 1
						case 3:
							bad.Object.Size++
						case 4:
							bad.Object.Owner = id()
						case 5:
							bad.Object.Version = "v2"
						case 6:
							bad.EOF = true
						case 7:
							bad.Next++
						}
						if tr.Append(bad) == nil || tr.Offset() != off {
							t.Fatal(i)
						}
					}
				}
				if c.EOF {
					bad := c
					bad.Bytes = bytes.Clone(b)
					bad.Bytes[0] ^= 1
					bad.Digest = sha256.Sum256(bad.Bytes)
					if tr.Append(bad) == nil || tr.Offset() != off {
						t.Fatal("full digest")
					}
				}
				first := tr.Append(c)
				duplicate := tr.Append(c)
				if first != nil || duplicate != nil || tr.Offset() != end {
					t.Fatal(off)
				}
				t.Logf("offset=%d length=%d sha256=%x", off, len(b), c.Digest)
				pages++
			}
			got, e := tr.Finish()
			if e != nil || !bytes.Equal(got, data) || pages != want {
				t.Fatal(e, pages)
			}
			t.Logf("pages=%d local JSON max=%d full=%x", pages, largest, obj.Digest)
		})
	}
}
