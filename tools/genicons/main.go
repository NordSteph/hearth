// Command genicons генерирует иконки PWA для Hearth (фаза 4).
//
// Результат коммится в репозиторий: internal/web/app/icon-192.png и
// icon-512.png. Прогон: go run ./tools/genicons (из корня репозитория).
// Только стандартная библиотека: image, image/png, os, path/filepath.
//
// Дизайн: тёмная плашка (цвет страницы #14161a) со скруглёнными углами и
// синяя буква «H» (акцентный цвет #2d5bff, как на сервер-странице).
// Рендер с 4-кратным суперсэмплингом и усреднением — сглаженные края.
package main

import (
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
)

const (
	ss      = 4    // суперсэмплинг
	cornerK = 0.20 // радиус скругления, доля стороны
	insetK  = 0.0  // внутренний отступ плашки
	barWK   = 0.13 // ширина вертикального штриха «H», доля стороны
	hWidthK = 0.50 // полная ширина «H», доля стороны
	vPadK   = 0.25 // вертикальный отступ «H», доля стороны
	crossHK = 0.07 // толщина перекладины, доля стороны
)

var (
	bgColor = color.NRGBA{R: 0x14, G: 0x16, B: 0x1a, A: 0xff} // #14161a
	fgColor = color.NRGBA{R: 0x2d, G: 0x5b, B: 0xff, A: 0xff} // #2d5bff
)

func main() {
	outDir := filepath.Join("internal", "web", "app")
	for _, size := range []int{192, 512} {
		name := fmt.Sprintf("icon-%d.png", size)
		img := renderIcon(size)
		path := filepath.Join(outDir, name)
		f, err := os.Create(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create %s: %v\n", path, err)
			os.Exit(1)
		}
		if err := png.Encode(f, img); err != nil {
			fmt.Fprintf(os.Stderr, "encode %s: %v\n", name, err)
			f.Close()
			os.Exit(1)
		}
		if err := f.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close %s: %v\n", name, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %s (%dx%d)\n", path, size, size)
	}
}

// renderIcon рисует иконку size×size пикселей.
func renderIcon(size int) image.Image {
	// 1. Рендер в увеличенном буфере.
	S := size * ss
	hi := image.NewNRGBA(image.Rect(0, 0, S, S))
	radius := float64(S) * cornerK
	inset := float64(S) * insetK
	barW := float64(S) * barWK
	hW := float64(S) * hWidthK
	vPad := float64(S) * vPadK
	crossH := float64(S) * crossHK

	// Геометрия «H» (центрирована).
	left := (float64(S) - hW) / 2
	right := left + hW - barW
	top := vPad
	bottom := float64(S) - vPad
	crossTop := (float64(S) - crossH) / 2

	for y := 0; y < S; y++ {
		fy := float64(y) + 0.5
		for x := 0; x < S; x++ {
			fx := float64(x) + 0.5
			var c color.NRGBA
			switch {
			case !inRoundedRect(fx, fy, inset, inset, float64(S)-2*inset, float64(S)-2*inset, radius):
				c = color.NRGBA{A: 0} // прозрачно вне плашки
			case inRect(fx, fy, left, top, barW, bottom-top): // левый штрих
				c = fgColor
			case inRect(fx, fy, right, top, barW, bottom-top): // правый штрих
				c = fgColor
			case inRect(fx, fy, left+barW, crossTop, right-left-barW, crossH): // перекладина
				c = fgColor
			default:
				c = bgColor
			}
			hi.Set(x, y, c)
		}
	}

	// 2. Усреднение ss×ss блоков в итоговый размер.
	out := image.NewNRGBA(image.Rect(0, 0, size, size))
	for y := 0; y < size; y++ {
		for x := 0; x < size; x++ {
			var r, g, b, a uint32
			for dy := 0; dy < ss; dy++ {
				for dx := 0; dx < ss; dx++ {
					c := hi.NRGBAAt(x*ss+dx, y*ss+dy)
					r += uint32(c.R)
					g += uint32(c.G)
					b += uint32(c.B)
					a += uint32(c.A)
				}
			}
			var n uint32 = ss * ss
			out.SetNRGBA(x, y, color.NRGBA{
				R: uint8(r / n), G: uint8(g / n), B: uint8(b / n), A: uint8(a / n),
			})
		}
	}
	return out
}

// inRect — попиксельная проверка: точка внутри прямоугольника [x0,y0,w,h].
func inRect(fx, fy, x0, y0, w, h float64) bool {
	return fx >= x0 && fx < x0+w && fy >= y0 && fy < y0+h
}

// inRoundedRect — точка внутри скруглённого прямоугольника.
func inRoundedRect(fx, fy, x0, y0, w, h, radius float64) bool {
	if !inRect(fx, fy, x0, y0, w, h) {
		return false
	}
	// Центр каждого скруглённого угла.
	corners := [4][2]float64{
		{x0 + radius, y0 + radius},
		{x0 + w - radius, y0 + radius},
		{x0 + radius, y0 + h - radius},
		{x0 + w - radius, y0 + h - radius},
	}
	// Проверка только тех углов, к которым точка ближе всего.
	for _, c := range corners {
		if fx < c[0]-radius || fx > c[0]+radius || fy < c[1]-radius || fy > c[1]+radius {
			continue
		}
		dx := fx - c[0]
		dy := fy - c[1]
		if dx*dx+dy*dy > radius*radius {
			return false
		}
	}
	return true
}
