EscalAlert - revised course demo paper (ACM sigconf)

The author information (Heba Awwad, ID 12457140) is taken from the supplied
four-page PDF. The GitHub link is retained on page 1. At the author's request
the demo-video placeholder has been removed. The course instructions require
both URLs on page 1; submit the video link separately via Slack and obtain
the instructor's approval if the link is to remain omitted from the paper.

Revisions:
- The HLL table now presents exact/approximate error, memory and runtime.
  Real-replay error comes from the separate window-accuracy experiment.
- The stored-data Spark SQL analytics script is identified in the system text.
- Scenario 3 distinguishes dashboard input-rate plots from archived HLL plots.
- All previously measured values and original figures are preserved.

1. Upload this ZIP as a NEW project in Overleaf (New Project > Upload Project).
   Do not overwrite the existing project.
2. Compile main.tex with pdfLaTeX and recompile if references are unresolved.
3. Verify that the content (including figures/tables) fits within four pages,
   with at most one additional references-only page. Confirm the HLL table
   fits the column, all six references resolve, and the GitHub link works.
   The acmart class is unavailable in the local review environment, so
   the revised version's final PDF pagination has not been verified.
4. Download the revised PDF and LaTeX source ZIP. After reviewing them,
   place the source files (main.tex, references.bib, figures/) and PDF in
   EscalAlert/paper/. Commit and push only after review.
5. Keep the original paper and experimental data unchanged.

The archived accuracy, state-memory/rate experiments and validation CSVs
remain the evidence for the reported figures. The paper documents historical
replay, not conflict prediction. A live demo and separate narrated video
(no more than five minutes) are still required.

Read two demonstration-track papers before submission, as required:
Spade (PVLDB 2024): https://www.vldb.org/pvldb/vol17/p4253-jiang.pdf
Mach (PVLDB 2024): https://vic-li.me/pubs/2024-vldb-demo-mach.pdf
