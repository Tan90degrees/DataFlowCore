package main

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type sampleValue struct {
	pss, ticks int64
	processes  int
}

type processStat struct{ ticks int64 }

func sample(heads []int) (sampleValue, error) {
	var stat sampleValue
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return stat, err
	}
	processes := map[int]processStat{}
	children := map[int][]int{}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		raw, err := os.ReadFile("/proc/" + entry.Name() + "/stat")
		if err != nil {
			continue
		}
		end := bytes.LastIndexByte(raw, ')')
		if end < 0 {
			continue
		}
		fields := strings.Fields(string(raw[end+1:]))
		if len(fields) < 13 {
			continue
		}
		parent, pErr := strconv.Atoi(fields[1])
		user, uErr := strconv.ParseInt(fields[11], 10, 64)
		system, sErr := strconv.ParseInt(fields[12], 10, 64)
		if pErr != nil || uErr != nil || sErr != nil {
			continue
		}
		processes[pid] = processStat{user + system}
		children[parent] = append(children[parent], pid)
	}
	pids := append([]int(nil), heads...)
	seen := map[int]bool{}
	for j := 0; j < len(pids); j++ {
		pid := pids[j]
		if seen[pid] {
			continue
		}
		seen[pid] = true
		pids = append(pids, children[pid]...)
		record, ok := processes[pid]
		if !ok {
			if j < len(heads) {
				return stat, fmt.Errorf("process %d exited during sampling", pid)
			}
			continue
		}
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/smaps_rollup", pid))
		if err != nil {
			if j < len(heads) {
				return stat, err
			}
			continue
		}
		for _, line := range bytes.Split(data, []byte{'\n'}) {
			if value, found := bytes.CutPrefix(line, []byte("Pss:")); found {
				fields := bytes.Fields(value)
				if len(fields) == 0 {
					return stat, fmt.Errorf("invalid PSS for %d", pid)
				}
				count, err := strconv.ParseInt(string(fields[0]), 10, 64)
				if err != nil {
					return stat, err
				}
				stat.pss += count
				stat.ticks += record.ticks
				stat.processes++
				break
			}
		}
	}
	return stat, nil
}

func writePDF(path string, width, height, pages int) error {
	var data, graphics bytes.Buffer
	data.WriteString("%PDF-1.4\n")
	offsets := []int{0}
	object := func(body string) {
		offsets = append(offsets, data.Len())
		fmt.Fprintf(&data, "%d 0 obj\n%s\nendobj\n", len(offsets)-1, body)
	}
	object("<< /Type /Catalog /Pages 2 0 R >>")
	var kids bytes.Buffer
	for i := 0; i < pages; i++ {
		fmt.Fprintf(&kids, "%d 0 R ", i+5)
	}
	object(fmt.Sprintf("<< /Type /Pages /Count %d /Kids [%s] >>", pages, kids.String()))
	object("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
	for y := 32; y < height-32; y += 16 {
		fmt.Fprintf(&graphics, "0.17 0.18 0.21 rg BT /F1 10 Tf 28 %d Td (DataFlow file pipeline benchmark: scanned-page graphics and text.) Tj ET\n", y)
		if y%48 == 32 {
			for x := 28; x < width-48; x += 15 {
				fmt.Fprintf(&graphics, "%.2f %.2f %.2f rg %d %d %d 3 re f\n", float64((x*y)%67)/100, float64((x+y)%85)/100, float64((x*x+y)%91)/100, x, y-5, 6+(x*y)%8)
			}
		}
	}
	object(fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", graphics.Len(), graphics.String()))
	for i := 0; i < pages; i++ {
		object(fmt.Sprintf("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 %d %d] /Resources << /Font << /F1 3 0 R >> >> /Contents 4 0 R >>", width, height))
	}
	xref := data.Len()
	fmt.Fprintf(&data, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, offset := range offsets[1:] {
		fmt.Fprintf(&data, "%010d 00000 n \n", offset)
	}
	fmt.Fprintf(&data, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), xref)
	return os.WriteFile(path, data.Bytes(), 0640)
}
