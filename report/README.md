# LM-054: IEEE-format project report

The final CMPE 273 report, written with the official IEEE conference class
(`IEEEtran`, `conference` option) and IEEE citation style (`IEEEtran.bst`).

**Read it:** [`ledgermesh-report.pdf`](ledgermesh-report.pdf)

| File | What it is |
|---|---|
| `ledgermesh-report.tex` | The report source. The architecture diagram (Fig. 1) is drawn in TikZ inside it. |
| `references.bib` | The bibliography (25 entries, BibTeX). |
| `figures/make_figures.py` | Draws Figs. 2 to 6 from the committed LM-037 analysis. |
| `figures/*.pdf` | The generated figures, committed so the report builds without Python. |
| `ledgermesh-report.pdf` | The built report, committed so it can be read and submitted directly. |

## Build

One command, from the repository root:

```bash
make report          # -> report/ledgermesh-report.pdf
```

It runs `latexmk -pdf` (pdflatex and BibTeX, as many passes as needed). It
needs TeX Live with `IEEEtran`, TikZ and `latexmk`. On Debian or Ubuntu:

```bash
sudo apt-get install latexmk texlive-latex-base texlive-latex-recommended \
  texlive-latex-extra texlive-fonts-recommended texlive-publishers texlive-pictures
```

On macOS, MacTeX includes everything. Overleaf also works: upload `report/`
and compile `ledgermesh-report.tex` with pdfLaTeX.

`make report-clean` removes the intermediate files.

CI builds the PDF on every pull request that changes `report/`
(`.github/workflows/report.yml`), fails on a LaTeX error, an unresolved
citation or reference, or a font that is not embedded, and uploads the PDF as
the `ledgermesh-report` artifact.

## Figures

Every number in the results section comes from
[`docs/experiments/lm037/analysis.json`](../docs/experiments/lm037/analysis.json)
(LM-037), which is generated from the LM-036 results. Figs. 2 to 6 plot the
same metrics as the LM-037 SVG charts, redrawn as vector PDFs sized for an IEEE
column with 7 to 8 pt text, so they stay readable at normal zoom. Each bar is
the mean of the valid trials and the whiskers are the minimum and maximum.

If the analysis changes, regenerate the figures, rebuild, and re-check every
number quoted in the text and in Table III:

```bash
make report-figures  # uv run --with matplotlib python report/figures/make_figures.py
make report
```

## Before submission

These steps need people, not tools. Tick them in issue #66.

- [ ] All four team members review the technical content and the author list.
      Shailen's and Deven's surnames are not in the repository; add them to the
      `\author` block, the PDF metadata (`pdfauthor`) and the two `misc`
      entries in `references.bib`.
- [ ] Plagiarism and citation review: every reference is a primary or
      authoritative source, and the text is the team's own wording.
- [ ] Confirm with the instructor that the hosted URL and the repository URL
      may appear in the PDF.
