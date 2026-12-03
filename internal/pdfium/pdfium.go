// Package pdfium binds the stable PDFium C API. All calls share one mutex
// because PDFium does not support concurrent calls within one process.
package pdfium

import (
	"fmt"
	"image"
	"math"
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
	bitmap    func(int32, int32, int32) uintptr
	destroy   func(uintptr)
	fill      func(uintptr, int32, int32, int32, int32, uint32) int32
	render    func(uintptr, uintptr, int32, int32, int32, int32, int32, int32)
	buffer    func(uintptr) unsafe.Pointer
	stride    func(uintptr) int32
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
		{"FPDFBitmap_Create", &lib.bitmap}, {"FPDFBitmap_Destroy", &lib.destroy},
		{"FPDFBitmap_FillRect", &lib.fill}, {"FPDF_RenderPageBitmap", &lib.render},
		{"FPDFBitmap_GetBuffer", &lib.buffer}, {"FPDFBitmap_GetStride", &lib.stride},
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

func (d *Document) Render(page, width, height int) (image.Image, error) {
	mu.Lock()
	defer mu.Unlock()
	lib := d.lib
	p := lib.loadPage(d.handle, int32(page))
	if p == 0 {
		return nil, fmt.Errorf("cannot load PDF page %d", page+1)
	}
	defer lib.closePage(p)
	w, h := int32(width), int32(height)
	bitmap := lib.bitmap(w, h, 1)
	if bitmap == 0 {
		return nil, fmt.Errorf("cannot allocate PDF page bitmap")
	}
	defer lib.destroy(bitmap)
	lib.fill(bitmap, 0, 0, w, h, 0xffffffff)
	const reverseByteOrder = 0x10
	lib.render(bitmap, p, 0, 0, w, h, 0, reverseByteOrder)
	ptr, stride := lib.buffer(bitmap), int(lib.stride(bitmap))
	if ptr == nil || stride < width*4 {
		return nil, fmt.Errorf("invalid bitmap returned by PDFium")
	}
	// The Go image remains valid after the native bitmap is destroyed.
	result := image.NewRGBA(image.Rect(0, 0, width, height))
	pixels := unsafe.Slice((*byte)(ptr), stride*height)
	for y := 0; y < height; y++ {
		copy(result.Pix[y*result.Stride:(y+1)*result.Stride], pixels[y*stride:y*stride+width*4])
	}
	return result, nil
}
