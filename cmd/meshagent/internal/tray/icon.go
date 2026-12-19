package tray

import (
	"bytes"
	"image"
	"image/color"
	"image/png"
)

// stateIconPNG draws a 32x32 status dot: a white ring around the state color,
// matching the geometry of the generated Windows tray icon.
func stateIconPNG(rgb uint32) []byte {
	const n = 32
	img := image.NewRGBA(image.Rect(0, 0, n, n))
	fill := color.RGBA{R: byte(rgb >> 16), G: byte(rgb >> 8), B: byte(rgb), A: 255}
	ring := color.RGBA{R: 255, G: 255, B: 255, A: 255}
	clear := color.RGBA{A: 0}

	for y := 0; y < n; y++ {
		for x := 0; x < n; x++ {
			dx := 2*x - (n - 1)
			dy := 2*y - (n - 1)
			d2 := dx*dx + dy*dy
			switch {
			case d2 > 30*30:
				img.SetRGBA(x, y, clear)
			case d2 > 27*27:
				img.SetRGBA(x, y, ring)
			default:
				img.SetRGBA(x, y, fill)
			}
		}
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return nil
	}
	return buf.Bytes()
}
