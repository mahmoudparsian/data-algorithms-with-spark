# Sample Data

Larger sample inputs shared by several programs. Small inputs live next
to the programs that use them (in each chapter's `python/` folder or in
the Scala project's `data/` folder).

| File | Contents | Used by |
|------|----------|---------|
| [`chap02/sample.fasta`](chap02/sample.fasta) | a few short DNA sequences (FASTA) | [Chapter 2](../code/chap02/) DNA base count |
| [`chap02/sp1.fastq`](chap02/sp1.fastq) | DNA reads with quality scores (FASTQ) | [Chapter 2](../code/chap02/) |
| [`chap02/human_g1k_v37_chr1_59kb.fasta`](chap02/human_g1k_v37_chr1_59kb.fasta) | 59 KB of human chromosome 1 | [Chapter 2](../code/chap02/) |
| [`chap02/NC_000907.1.fasta`](chap02/NC_000907.1.fasta) | a 1.8 MB bacterial genome (*Haemophilus influenzae*) | [Chapter 2](../code/chap02/) |
| [`chap06/flightdata2018.json`](chap06/flightdata2018.json) | 2018 US flights, one JSON object per line (airports as vertices, flights as edges) | exercises for [Chapter 6](../code/chap06/) (not used by a program) |

Real-size data sets that are not included (MovieLens 25M, human
chromosomes) are listed in [Running the Programs](../docs/running_the_programs.md#large-data-sets).
