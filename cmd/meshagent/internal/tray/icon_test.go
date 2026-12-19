package tray

import (
	"bytes"
	"image/color"
	"image/png"
	"testing"
)

func TestStateIconPNG(t *testing.T) {
	for _, tc := range []struct {
		name string
		rgb  uint32
	}{
		{"connecting", 0x0D6EFD},
		{"online", 0x198754},
		{"stale", 0xFFC107},
		{"reconnecting", 0xDC3545},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := stateIconPNG(tc.rgb)
			if len(raw) == 0 {
				t.Fatal("empty PNG")
			}
			img, err := png.Decode(bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			if b := img.Bounds(); b.Dx() != 32 || b.Dy() != 32 {
				t.Fatalf("size %dx%d", b.Dx(), b.Dy())
			}
			wantFill := color.NRGBA{R: byte(tc.rgb >> 16), G: byte(tc.rgb >> 8), B: byte(tc.rgb), A: 255}
			if got := color.NRGBAModel.Convert(img.At(16, 16)).(color.NRGBA); got != wantFill {
				t.Fatalf("center = %+v, want %+v", got, wantFill)
			}
			if got := color.NRGBAModel.Convert(img.At(1, 16)).(color.NRGBA); got != (color.NRGBA{R: 255, G: 255, B: 255, A: 255}) {
				t.Fatalf("ring = %+v, want white", got)
			}
			if _, _, _, a := img.At(0, 0).RGBA(); a != 0 {
				t.Fatalf("corner alpha = %d, want transparent", a)
			}
		})
	}
}
