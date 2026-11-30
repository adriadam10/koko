package asciinema

import (
	"github.com/charmbracelet/x/ansi"
	vt "go.mitchellh.com/libghostty"
)

type castScreen struct {
	terminal       *vt.Terminal
	formatter      *vt.Formatter
	parser         *ansi.Parser
	enterAlternate bool
	primary        string
}

func newCastScreen(header Header) (*castScreen, error) {
	term, err := vt.NewTerminal(vt.WithSize(uint16(header.Width), uint16(header.Height)), vt.WithMaxScrollback(0))
	if err != nil {
		return nil, err
	}
	formatter, err := vt.NewFormatter(term,
		vt.WithFormatterFormat(vt.FormatterFormatVT), vt.WithFormatterTrim(true),
		vt.WithFormatterExtraCursor(true), vt.WithFormatterExtraStyle(true),
		vt.WithFormatterExtraModes(true), vt.WithFormatterExtraScrollingRegion(true),
		vt.WithFormatterExtraCharsets(true), vt.WithFormatterExtraTabstops(true),
		vt.WithFormatterExtraPalette(true), vt.WithFormatterExtraHyperlink(true))
	if err != nil {
		term.Close()
		return nil, err
	}
	s := &castScreen{terminal: term, formatter: formatter, parser: ansi.NewParser()}
	s.parser.SetHandler(ansi.Handler{HandleCsi: func(cmd ansi.Cmd, params ansi.Params) {
		if cmd.Prefix() != '?' || cmd.Final() != 'h' {
			return
		}
		for _, p := range params {
			switch p.Param(0) {
			case 47, 1047, 1049:
				s.enterAlternate = true
			}
		}
	}})
	return s, nil
}
func (s *castScreen) close() { s.formatter.Close(); s.terminal.Close() }

// Capture the primary buffer before an application enters its alternate screen.
// A part opened in vim or top can then restore the shell when that app exits.
func (s *castScreen) write(text string) error {
	data := []byte(text)
	start := 0
	for i, b := range data {
		s.parser.Advance(b)
		if !s.enterAlternate {
			continue
		}
		s.enterAlternate = false
		s.terminal.VTWrite(data[start:i])
		start = i
		active, err := s.terminal.ActiveScreen()
		if err != nil {
			return err
		}
		if active == vt.ScreenPrimary {
			s.primary, err = s.formatter.FormatString()
			if err != nil {
				return err
			}
		}
	}
	s.terminal.VTWrite(data[start:])
	return nil
}

func (s *castScreen) snapshot() (string, error) {
	active, err := s.terminal.ActiveScreen()
	if err != nil {
		return "", err
	}
	snapshot, err := s.formatter.FormatString()
	if err != nil {
		return "", err
	}
	if active == vt.ScreenAlternate {
		snapshot = s.primary + "\x1b[?1049h" + snapshot
	}
	return snapshot, nil
}
