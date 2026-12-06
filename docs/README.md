# docs/: our working notes (not project deliverables)

| File | What it is |
|---|---|
| `brief.pdf` | The original assessment brief, unchanged |
| `01-requirements-checklist.md` | Every rule in the brief as a checkbox, with its section number; the final verification list |
| `02-architecture.md` | Architecture decisions with trade-offs and rejected alternatives (now at revision 2); the source for ARCHITECTURE.md and DSA.md |
| `03-decision-log.md` | Running log of decisions and AI mistakes (#1–#6 so far), plus unverified claims R1–R9 |
| `04-build-phases.md` | Phases 0–6, each with build scope, test gate and time budget |
| `../CLAUDE.md` | Build rules Claude Code loads automatically every session: invariants, constraints, report format |

The deliverables (`README.md`, `ARCHITECTURE.md`, `DSA.md`) live at the repo root. This folder is
excluded from Docker images through `.dockerignore`.
