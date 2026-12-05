# Team tasks (deadline: Tuesday 1 December 2026, 11:59 PM)

Rule: each person edits only their own files, so Git never has merge conflicts.
Always run `git pull` before starting and before pushing.

## Today (Monday 30 Nov): push a first version of your files
| Who | Files to create/edit | Commit message example |
|---|---|---|
| Farzana | `README.md`, `docs/protocol_spec.md`, `docs/TEAM_TASKS.md`, `docs/report/02_protocol_and_design.md` (finish the TODOs) | "Update README and protocol spec" |
| Aafia | `docs/report/01_introduction_and_background.md`, `docs/report/05_references.md` | "Add report introduction and references" |
| Eesha | `docs/real_laptop_test.md` (run the checklist, fill the table), `docs/demo_script.md` (read it, run it once, fix wrong steps) | "Add real laptop test results" |

## Tomorrow (Tuesday 1 Dec): finish and submit
| Time | Who | Task |
|---|---|---|
| Morning | Aafia | `docs/report/03_results.md`: paste graphs from `results/`, write 2-3 sentences per graph |
| Morning | Eesha | `docs/report/04_demo_testing_limitations.md`, demo rehearsal x3 (kill a peer mid-download) |
| Midday | Farzana | Merge everything into one PDF report (Word or Markdown to PDF), final README check |
| 3 PM | All | Full demo rehearsal together, fix any last issue |
| 6 PM | Farzana | Final `git pull`, make the zip (report PDF + all code + instructions), submit on LMS |
| 9 PM | All | Buffer only. Do not start new work. |

## Git steps for teammates
```
git clone https://github.com/farzana467/P2p_Udp_Groupchat.git
cd P2p_Udp_Groupchat
git pull
(edit your files)
git add docs/report/01_introduction_and_background.md
git commit -m "Add report introduction"
git push
```
If the invitation is pending: open github.com/farzana467/P2p_Udp_Groupchat/invitations and accept.
If `git pull` opens a screen full of `~`: press Esc, type `:wq`, press Enter.
