// Package pdfium binds the stable PDFium C API. All calls share one mutex
// because PDFium does not support concurrent calls within one process.
package pdfium

import (
	"fmt"
	"image"
	"math"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

type library struct {
	load      func(string, string) uintptr
	close     func(uintptr)
	count     func(uintptr) int32
	size      func(uintptr, int32, *float64, *float64) int32
	loadPage  func(uintptr, int32) uintptr
	closePage func(uintptr)
	bitmap    func(int32, int32, int32, unsafe.Pointer, int32) uintptr
	destroy   func(uintptr)
	fill      func(uintptr, int32, int32, int32, int32, uint32) int32
	render    func(uintptr, uintptr, int32, int32, int32, int32, int32, int32)
}

var mu sync.Mutex
var loaded *library
var libraryPath string

type Document struct {
	lib    *library
	handle uintptr
	Count  int
}

func Open(path, file string) (*Document, error) {
	mu.Lock()
	defer mu.Unlock()
	if loaded == nil {
		lib, err := bind(path)
		if err != nil {
			return nil, err
		}
		loaded = lib
		libraryPath = path
	} else if path != libraryPath {
		return nil, fmt.Errorf("PDFium is already loaded from %s", libraryPath)
	}
	handle := loaded.load(file, "")
	if handle == 0 {
		return nil, fmt.Errorf("cannot open PDF (invalid, unsupported or password protected)")
	}
	count := int(loaded.count(handle))
	if count <= 0 {
		loaded.close(handle)
		return nil, fmt.Errorf("PDF has no readable pages")
	}
	return &Document{loaded, handle, count}, nil
}

func bind(path string) (*library, error) {
	handle, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		return nil, err
	}
	lib := &library{}
	var init func()
	symbols := []struct {
		name string
		fn   any
	}{
		{"FPDF_InitLibrary", &init}, {"FPDF_LoadDocument", &lib.load}, {"FPDF_CloseDocument", &lib.close},
		{"FPDF_GetPageCount", &lib.count}, {"FPDF_GetPageSizeByIndex", &lib.size},
		{"FPDF_LoadPage", &lib.loadPage}, {"FPDF_ClosePage", &lib.closePage},
		{"FPDFBitmap_CreateEx", &lib.bitmap}, {"FPDFBitmap_Destroy", &lib.destroy},
		{"FPDFBitmap_FillRect", &lib.fill}, {"FPDF_RenderPageBitmap", &lib.render},
	}
	for _, s := range symbols {
		pointer, err := purego.Dlsym(handle, s.name)
		if err != nil {
			purego.Dlclose(handle)
			return nil, err
		}
		purego.RegisterFunc(s.fn, pointer)
	}
	init()
	return lib, nil
}

func (d *Document) Close() {
	mu.Lock()
	defer mu.Unlock()
	if d.handle != 0 {
		d.lib.close(d.handle)
		d.handle = 0
	}
}

func (d *Document) Size(page, dpi, maxPixels int) (int, int, error) {
	mu.Lock()
	defer mu.Unlock()
	var w, h float64
	if d.lib.size(d.handle, int32(page), &w, &h) == 0 {
		return 0, 0, fmt.Errorf("cannot read PDF page %d geometry", page+1)
	}
	width, height := math.Ceil(w*float64(dpi)/72), math.Ceil(h*float64(dpi)/72)
	if math.IsNaN(width) || math.IsNaN(height) || width < 1 || height < 1 || width*height > float64(maxPixels) {
		return 0, 0, fmt.Errorf("PDF page %d exceeds max_page_pixels or has invalid geometry", page+1)
	}
	return int(width), int(height), nil
}

// Render draws the page directly into caller-owned pixels. The bitmap is
// destroyed before the pinned backing storage can be released or reused.
func (d *Document) Render(page int, result *image.RGBA) error {
	mu.Lock()
	defer mu.Unlock()
	lib := d.lib
	handle := lib.loadPage(d.handle, int32(page))
	if handle == 0 {
		return fmt.Errorf("cannot load PDF page %d", page+1)
	}
	defer lib.closePage(handle)
	w, h := int32(result.Rect.Dx()), int32(result.Rect.Dy())
	if w <= 0 || h <= 0 || result.Stride < int(w)*4 || len(result.Pix) < result.Stride*int(h) {
		return fmt.Errorf("invalid bitmap buffer for PDF page %d", page+1)
	}
	var pin runtime.Pinner
	pin.Pin(&result.Pix[0])
	defer pin.Unpin()
	const bgra = 4
	bitmap := lib.bitmap(w, h, bgra, unsafe.Pointer(&result.Pix[0]), int32(result.Stride))
	if bitmap == 0 {
		return fmt.Errorf("cannot create PDF page bitmap")
	}
	defer lib.destroy(bitmap)
	if lib.fill(bitmap, 0, 0, w, h, 0xffffffff) == 0 {
		return fmt.Errorf("cannot initialize PDF page bitmap")
	}
	const reverseByteOrder = 0x10
	lib.render(bitmap, handle, 0, 0, w, h, 0, reverseByteOrder)
	return nil
}
