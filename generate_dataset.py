import argparse
import random
from pathlib import Path

import pymupdf

TOPIC_TERMS = [
    "parallel",
    "distributed",
    "mapreduce",
    "multiprocessing",
    "threadpool",
    "asyncio",
    "redis",
    "grpc",
    "mutex",
    "deadlock",
    "gil",
    "throughput",
    "latency",
    "worker",
    "queue",
    "fault-tolerance",
    "serialization",
    "idempotency",
    "partition",
    "benchmark",
    "podman",
    "container",
]

SENTENCE_TEMPLATES = [
    "In {t1} computing, reducing {t2} requires minimizing {t3} overhead across nodes.",
    "The {t1} architecture coordinates every {t2} while avoiding {t3} under heavy load.",
    "During the {t1} experiment, engineers measured {t2} versus {t3} using repeated trials.",
    "Proper {t1} design isolates failures so a {t2} issue never halts the entire {t3} pipeline.",
    "Comparing {t1} against {t2} highlights how {t3} impacts CPU utilization on multi-core hosts.",
]


def _build_page_text(rng: random.Random, paragraphs: int) -> str:
    blocks: list[str] = []
    for _ in range(paragraphs):
        sentences = []
        for _ in range(rng.randint(3, 5)):
            t1, t2, t3 = rng.sample(TOPIC_TERMS, 3)
            tpl = rng.choice(SENTENCE_TEMPLATES)
            sentences.append(tpl.format(t1=t1, t2=t2, t3=t3))
        blocks.append(" ".join(sentences))
    return "\n\n".join(blocks)


def generate_dataset(
    out_dir: Path,
    txt_count: int,
    pdf_count: int,
    pages_max: int,
    clean: bool,
    seed: int = 42,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if clean:
        for path in out_dir.iterdir():
            if path.is_file() and path.suffix.lower() in {".txt", ".pdf"}:
                path.unlink()

    rng = random.Random(seed)

    for idx in range(1, txt_count + 1):
        paragraphs = rng.randint(25, 90)
        content = f"Document TXT #{idx:03d}\n\n" + _build_page_text(rng, paragraphs)
        (out_dir / f"doc_txt_{idx:03d}.txt").write_text(content, encoding="utf-8")

    for idx in range(1, pdf_count + 1):
        page_total = rng.randint(2, max(2, pages_max))
        doc = pymupdf.open()
        try:
            for page_no in range(1, page_total + 1):
                page = doc.new_page()
                body = (
                    f"Document PDF #{idx:03d} - Page {page_no}/{page_total}\n\n"
                    + _build_page_text(rng, rng.randint(6, 10))
                )
                rect = pymupdf.Rect(48, 48, 547, 794)
                page.insert_textbox(rect, body, fontsize=10)
            doc.save(out_dir / f"doc_pdf_{idx:03d}.pdf")
        finally:
            doc.close()

    # Deliberately corrupted PDF to demonstrate fault isolation per worker.
    (out_dir / "corrupted_sample.pdf").write_bytes(b"%PDF-1.4\nBROKEN_INVALID_BYTES\n")

    print(
        f"Generated {txt_count} TXT files, {pdf_count} PDF files, "
        f"and 1 corrupted PDF in {out_dir}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic TXT/PDF search corpus.")
    parser.add_argument("--out-dir", type=Path, default=Path("documents"))
    parser.add_argument("--txt-count", type=int, default=120)
    parser.add_argument("--pdf-count", type=int, default=40)
    parser.add_argument("--pages-max", type=int, default=6)
    parser.add_argument("--clean", action="store_true")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    generate_dataset(
        out_dir=args.out_dir,
        txt_count=args.txt_count,
        pdf_count=args.pdf_count,
        pages_max=args.pages_max,
        clean=args.clean,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
