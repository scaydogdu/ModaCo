from pathlib import Path
from io import BytesIO
import shutil
import sys
from zipfile import ZipFile

from docx import Document
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK
from docx.shared import Inches, Pt


if len(sys.argv) != 3:
    raise SystemExit("usage: fill_form5.py <official-template.docx> <output.docx>")

SOURCE = Path(sys.argv[1]).resolve()
OUTPUT = Path(sys.argv[2]).resolve()


def fill(cell, text: str, size: float = 8.5) -> None:
    cell.text = text
    cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.TOP
    for paragraph in cell.paragraphs:
        paragraph.paragraph_format.space_after = Pt(2)
        paragraph.paragraph_format.line_spacing = 1.0
        for run in paragraph.runs:
            run.font.name = "Arial"
            run.font.size = Pt(size)


def main() -> None:
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(SOURCE, OUTPUT)
    document = Document(OUTPUT)

    # The template logo is a floating header shape that some renderers drop when
    # pagination changes. Reuse the same embedded asset as a stable header image.
    with ZipFile(SOURCE) as archive:
        logo = archive.read("word/media/image1.png")
    header_paragraph = document.sections[0].header.paragraphs[0]
    header_paragraph.clear()
    header_paragraph.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    header_paragraph.add_run().add_picture(BytesIO(logo), width=Inches(1.55))

    tool_rows = [
        (
            "OpenAI Codex (GPT-5 family)",
            "Adversarial architecture review; TypeScript/SQL implementation drafting; tests; ADR and appendix editing.",
            "4/5 — fast and thorough, but confident concurrency and scope suggestions still required trace-based verification.",
        ),
        (
            "Codex local document/PDF and verification tools",
            "Read the case-study PDF and Word template; run TypeScript, Vitest, PostgreSQL/Redis, Docker, and rendered-DOCX checks.",
            "5/5 — made requirements and mechanical claims directly checkable; not a substitute for engineering judgement.",
        ),
    ]
    for row, values in zip(document.tables[0].rows[1:], tool_rows):
        for cell, value in zip(row.cells, values):
            fill(cell, value)

    usage_rows = [
        (
            "Architecture review",
            "Prompt: “Go over it as a staff software architect to check every detail.” Supplied the brief and evolving decision record; asked for failure interleavings, hidden coupling, and deliverability gaps.",
            "Challenged suggestions individually, rejected a sequence-based fence after tracing commits, renamed misleading versions, and tiered implementation vs. production design.",
        ),
        (
            "Implementation",
            "Prompt: build the shareable GitHub repository from the case study and use architecture-decisions.md. Required working code, not a larger speculative design.",
            "Kept the runnable spine: resolver, schema, API, chunked ingest, epoch-fenced recompute, outbox, cache, Docker, CI, tests and reduced demos.",
        ),
        (
            "Verification and submission",
            "Asked for QA after each correction. Used exact compiler/test/database outputs and rendered the official Form 5 template; prohibited unsupported performance claims.",
            "Corrected type/schema inconsistencies, separated measured evidence from targets, condensed the ADR, and retained responsibility for every submitted claim.",
        ),
    ]
    for row, values in zip(document.tables[1].rows[1:], usage_rows):
        for cell, value in zip(row.cells, values):
            fill(cell, value, 8.0)

    challenge_rows = [
        (
            "A non-blocking PostgreSQL sequence was suggested instead of the singleton pricing-state row.",
            "Traced three transactions: two allocate epochs 10/11; 11 commits first; stale 10 can then commit after it. Allocation order is not commit order.",
            "Retained the singleton serialization fence and documented its promotion-write bottleneck. Added monotonic per-row and readiness guards.",
        ),
        (
            "The first implementation claimed pricing/source fences and replay deduplication that its SQL did not enforce; range reading also assumed one read filled the buffer.",
            "Traced update predicates and processed-event reads, then added stale-epoch/source, duplicate-delivery, lease-expiry, ingest/promotion-race and short-read tests.",
            "Added explicit version/epoch guards, real marker lookup, complete range streaming, worker checksum verification and bounded dead-lettering; reran the 500k ingest evidence.",
        ),
    ]
    for row, values in zip(document.tables[2].rows[1:], challenge_rows):
        for cell, value in zip(row.cells, values):
            fill(cell, value, 8.0)

    # Keep the branded header clear and the reflection block together on page 2.
    document.paragraphs[8].insert_paragraph_before().add_run().add_break(WD_BREAK.PAGE)

    fill(
        document.tables[3].cell(0, 0),
        "Estimated Ratio: 70% AI-generated / 30% human-crafted or heavily edited by volume. Human input was decisive for requirement interpretation, business precedence, challenge/rejection of incorrect or excessive proposals, verification, and final accountability.",
        9.0,
    )
    fill(
        document.tables[4].cell(0, 0),
        "Key Takeaway: AI was valuable as a fast architecture and implementation partner, but confident suggestions still needed executable tests and explicit transaction interleavings. It also tended to over-expand the production design. The best result came from treating AI output as reviewable engineering material—not evidence—and shrinking the plan to an honest working submission.",
        9.0,
    )

    document.save(OUTPUT)
    print(OUTPUT)


if __name__ == "__main__":
    main()
