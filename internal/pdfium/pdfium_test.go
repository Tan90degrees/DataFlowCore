package pdfium

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"os"
	"path/filepath"
	"testing"
)

func TestRenderReusesBufferAndPreservesColors(t *testing.T) {
	lib := os.Getenv("DATAFLOW_PDFIUM_LIBRARY")
	if lib == "" {
		t.Skip("DATAFLOW_PDFIUM_LIBRARY is unset")
	}
	var pdf bytes.Buffer
	pdf.WriteString("%PDF-1.4\n")
	offsets := []int{0}
	redCommands, blueCommands := "1 0 0 rg 0 0 10 20 re f\n", "0 0 1 rg 10 0 10 20 re f\n"
	stream := func(commands string) string {
		return fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", len(commands), commands)
	}
	for i, body := range []string{
		"<< /Type /Catalog /Pages 2 0 R >>",
		"<< /Type /Pages /Count 2 /Kids [3 0 R 4 0 R] >>",
		"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 20 20] /Resources << >> /Contents 5 0 R >>",
		"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 20 20] /Resources << >> /Contents 6 0 R >>",
		stream(redCommands),
		stream(blueCommands),
	} {
		offsets = append(offsets, pdf.Len())
		fmt.Fprintf(&pdf, "%d 0 obj\n%s\nendobj\n", i+1, body)
	}
	xref := pdf.Len()
	fmt.Fprintf(&pdf, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, offset := range offsets[1:] {
		fmt.Fprintf(&pdf, "%010d 00000 n \n", offset)
	}
	fmt.Fprintf(&pdf, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), xref)
	path := filepath.Join(t.TempDir(), "colors.pdf")
	if err := os.WriteFile(path, pdf.Bytes(), 0640); err != nil {
		t.Fatal(err)
	}
	doc, err := Open(lib, path)
	if err != nil {
		t.Fatal(err)
	}
	defer doc.Close()
	dst := image.NewRGBA(image.Rect(0, 0, 20, 20))
	if err = doc.Render(0, dst); err != nil {
		t.Fatal(err)
	}
	red := color.RGBA{R: 255, A: 255}
	white := color.RGBA{255, 255, 255, 255}
	if dst.RGBAAt(2, 2) != red || dst.RGBAAt(18, 2) != white {
		t.Fatalf("unexpected first page colors: %v %v", dst.RGBAAt(2, 2), dst.RGBAAt(18, 2))
	}
	if err = doc.Render(1, dst); err != nil {
		t.Fatal(err)
	}
	blue := color.RGBA{B: 255, A: 255}
	if dst.RGBAAt(2, 2) != white || dst.RGBAAt(18, 2) != blue {
		t.Fatalf("unexpected second page colors: %v %v", dst.RGBAAt(2, 2), dst.RGBAAt(18, 2))
	}
}
