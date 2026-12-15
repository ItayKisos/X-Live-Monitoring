# Ground-truth labeling protocol

How we assign labels to accounts in `user_labels_live`, how we compute
inter-annotator agreement (IAA), and what we promise in the paper.

## Two label layers

`user_labels_<suffix>.label` carries one label per user. We overload this
column across two non-overlapping layers:

### Identity labels (dashboard-oriented)

*What* the account is. Used for UI badges and Analytics slicing.

| Label         | Meaning                                                     |
| ------------- | ----------------------------------------------------------- |
| `politician`  | Elected official or candidate.                              |
| `journalist`  | Working journalist, opinion columnist, staff at an outlet.  |
| `influencer`  | High-reach human driver of narratives in the target domain. |
| `tech_leader` | Executive / investor / founder with tech-industry prominence. |
| `athlete`     | Competitive athlete (individual or team-affiliated).        |
| `celebrity`   | Entertainment / music / lifestyle public figure.            |
| `organization` | Official account for a company, NGO, or public body.       |
| `chameleon`   | Account with frequent identity flips — see `chameleon_users` signal. |

### Research labels (paper-oriented)

Bot-likelihood class. This is the layer the paper's ground truth and IAA
table ride on.

| Label         | Definition                                                       |
| ------------- | ---------------------------------------------------------------- |
| `bot`         | High-confidence automated account — posts on schedule, no human dialogue patterns, repeats content, minimal/cloned bio. |
| `suspect`     | Likely inauthentic but not definitive. Coordinated behaviour without the clean bot fingerprint. |
| `cyborg`      | Human-operated account using automation aids (scheduling, copy-paste templates, retweet rings). |
| `news`        | Verified or de-facto news outlet. Bot-like posting pattern is expected; not "suspect". |
| `normal`      | Regular human user; used as control. |
| `unknown`     | Reviewed, evidence inconclusive. |

Unlabeled accounts stay absent from the table — do not fill with
`unknown` unless explicitly reviewed. The identity and research label sets
do not share names, so a single column stays unambiguous: any consumer
can filter with `label IN (<layer-set>)`.

The per-reviewer history lives in the companion table
`user_label_rounds_<suffix>` (see migration `003_add_label_rounds.py`):
`(username, reviewer, label, note, round, assigned_at)` with a unique
`(username, reviewer, round)` key. That's what `compute_iaa.py` reads.

## Labeling procedure

1. Reviewer opens `/users/<username>` in the dashboard.
2. They read:
   - Last 50 tweets (both `tweets_users_posts_live` and hashtag matches)
   - Profile history (`user_profiles_live` — look for bio/handle flips)
   - Change history (edits / deletes)
   - Any triggered bot signals (`/suspicious`)
3. They assign a label and a short justification (free-text `note`).
4. Each account is labeled by at least two reviewers independently.
5. Disagreements are arbitrated by a third reviewer.

## Definitions, tightened

- **"Posts on schedule"** = Shannon entropy of hour-of-day < 2.5 bits over
  ≥30 posts AND std-dev of inter-post delta < 60 seconds for ≥20% of posts.
- **"No human dialogue patterns"** = <5% of posts are replies, and of those
  replies <10% receive further replies from the target user.
- **"Repeats content"** = ≥20% of posts have normalised text that matches
  another post from the same user within 30 days.
- **"Coordinated behaviour"** = user appears in ≥2 `amplification_ring` or
  `temporal_coordination` clusters with other labeled suspects.

Apply the checklist liberally — erring on `suspect` rather than `bot` when
unsure keeps the `bot` class precision high.

## Inter-annotator agreement (IAA)

Reported for every paper run.

- **Metric**: Cohen's κ for pairwise reviewers, Fleiss's κ when ≥3
  reviewers.
- **Acceptability threshold**: κ ≥ 0.6 ("substantial agreement") across
  the full label set. If lower, we re-examine the definitions above and
  re-label.
- **Script**: `paper/notebooks/compute_iaa.py` reads `user_label_rounds_<suffix>`
  (one row per reviewer per round), computes Cohen's κ for each reviewer
  pair and Fleiss's κ across all reviewers, and writes
  `paper/outputs/iaa.json` + `paper/outputs/table1_iaa.tex`.

## Privacy + ethics

- Accounts labeled `bot`, `suspect`, `cyborg` are **not** published by
  @handle in the paper. Supplementary data uses salted hashes
  (`sha256(handle + salt)[:12]`).
- Fixtures in `paper/fixtures/` use the same hashing; no raw handles leak
  through the reproducibility packet.
- Public figures (news outlets, elected officials labeled `news` or
  `influencer`) may be referenced by handle as they're already public.

## What we report in the paper

For every population-level claim involving labels:

- N labeled, broken down per label.
- Number of reviewers; IAA (Cohen's κ).
- 95% bootstrap CI for any classifier metric evaluated on the labels.
- Explicit statement of the labeling cutoff date.
