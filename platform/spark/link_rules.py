"""Правила связывания статей с репозиториями (S4-5, ADR-007). Чистые функции над DataFrame, без I/O.

Выход каждой rN_links: paper_key, repo_full_name, rule, confidence, evidence; одна строка на
(paper_key, repo_full_name, rule), при нескольких совпадениях берётся минимальная evidence.
"""

from pyspark.sql import Column, DataFrame, functions as F

CONF = {"R1": 0.9, "R2": 0.95, "R3": 0.5}
THRESHOLD = 0.7
RULES = ("R1", "R2", "R3")
EVIDENCE_MAX = 300

# То же, что repo_names.GH_REPO_PATTERN, но без учёта регистра; две группы: owner и name.
_GH_REGEX = r"(?i)(?<![A-Za-z0-9.-])(?:www\.)?github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)"
_REGEX_SPECIAL = r"([\\.^$|?*+()\[\]{}])"
_PAPER_ATTRS = ("comments", "journal_ref", "abstract")


def _clean(col: Column) -> Column:
    return F.lower(F.trim(col))


def _finish(df: DataFrame, rule: str) -> DataFrame:
    """Нормализация ключей, обрезка evidence, дедупликация по (paper_key, repo_full_name)."""
    return (
        df.select(
            F.trim(F.col("paper_key")).alias("paper_key"),
            _clean(F.col("repo_full_name")).alias("repo_full_name"),
            F.substring(F.col("evidence"), 1, EVIDENCE_MAX).alias("evidence"),
        )
        .filter(
            F.col("paper_key").isNotNull()
            & (F.col("paper_key") != "")
            & F.col("repo_full_name").isNotNull()
            & (F.col("repo_full_name") != "")
        )
        .groupBy("paper_key", "repo_full_name")
        .agg(F.min("evidence").alias("evidence"))
        .select(
            "paper_key",
            "repo_full_name",
            F.lit(rule).alias("rule"),
            F.lit(CONF[rule]).cast("double").alias("confidence"),
            "evidence",
        )
    )


def _word_pattern(t: Column) -> Column:
    return F.concat(F.lit(r"(?U)(?<![\w-])"), F.regexp_replace(t, _REGEX_SPECIAL, r"\\$1"), F.lit(r"(?![\w-])"))


def whole_word(text: Column, term: Column) -> Column:
    """term как целое слово в text, без учёта регистра: граница (?<![\\w-])...(?![\\w-]) (project_match.keyword_in_text)."""
    t = F.lower(F.trim(F.coalesce(term, F.lit(""))))
    return (F.length(t) > 0) & F.regexp_like(F.lower(F.coalesce(text, F.lit(""))), _word_pattern(t))


def name_in_text(text: Column, name: Column) -> Column:
    """Имя проекта целым словом в text (R3). Имя только из заглавных букв, где их не меньше двух (ROOT, CMSSW), ищется
    с учётом регистра: без этого ROOT находил «square root» и «Root Mean Square» (H3, 6 из 9 ошибок R3 после
    переименования ACTS и Combine). Остальные имена (XRootD, Awkward Array, hls4ml) ищутся без учёта регистра."""
    n = F.trim(F.coalesce(name, F.lit("")))
    all_caps = (n == F.upper(n)) & (F.length(F.regexp_replace(n, "[^A-Z]", "")) >= 2)
    exact = (F.length(n) > 0) & F.regexp_like(F.coalesce(text, F.lit("")), _word_pattern(n))
    return F.when(all_caps, exact).otherwise(whole_word(text, name))


def r1_links(papers: DataFrame, repos: DataFrame) -> DataFrame:
    """R1 (0.9): ссылка github.com/owner/name в comments, journal_ref, abstract или links[].url; репозиторий из реестра."""
    reg = repos.select(_clean(F.col("repo_full_name")).alias("repo_full_name")).distinct()
    empty_links = F.array().cast("array<struct<url:string,kind:string>>")
    texts = F.concat(
        F.array(*[F.struct(F.lit(a).alias("field"), F.col(a).alias("text")) for a in _PAPER_ATTRS]),
        F.transform(
            F.coalesce(F.col("links"), empty_links),
            lambda x: F.struct(F.lit("links").alias("field"), x["url"].alias("text")),
        ),
    )
    found = (
        papers.select("paper_key", F.explode(texts).alias("t"))
        .select(
            "paper_key",
            F.col("t.field").alias("field"),
            F.explode(F.regexp_extract_all(F.coalesce(F.col("t.text"), F.lit("")), F.lit(_GH_REGEX), F.lit(1))).alias("m"),
        )
        .withColumn("m", F.regexp_replace(F.col("m"), r"[./]+$", ""))
        .withColumn("m", F.regexp_replace(F.col("m"), r"(?i)\.git$", ""))
        .withColumn("m", F.regexp_replace(F.col("m"), r"[./]+$", ""))
        .withColumn("repo_full_name", F.lower(F.col("m")))
        .join(reg, "repo_full_name")
        .withColumn("evidence", F.concat(F.col("field"), F.lit(":github.com/"), F.col("repo_full_name")))
    )
    return _finish(found, "R1")


def _doi_key(col: Column) -> Column:
    c = _clean(col)
    c = F.regexp_replace(c, r"^https?://(dx\.)?doi\.org/", "")
    return F.regexp_replace(c, r"^doi:", "")


def _arxiv_key(col: Column) -> Column:
    c = _clean(col)
    c = F.regexp_replace(c, r"^https?://arxiv\.org/abs/", "")
    c = F.regexp_replace(c, r"^arxiv:", "")
    return F.regexp_replace(c, r"v\d+$", "")


def _nonempty(col: Column) -> Column:
    return F.when(F.length(col) > 0, col)


def r2_links(papers: DataFrame, software: DataFrame) -> DataFrame:
    """R2 (0.95): related_identifiers записи Zenodo (doi/arxiv) совпадают с doi/arxiv_id статьи."""
    arxiv_doi = r"^10\.48550/arxiv\.(.+)$"
    ids = (
        software.filter(F.col("repo_full_name").isNotNull() & (F.trim(F.col("repo_full_name")) != ""))
        .select("record_doi", "repo_full_name", F.explode(F.col("related_identifiers")).alias("r"))
        .select(
            "record_doi",
            "repo_full_name",
            F.col("r.relation").alias("relation"),
            F.col("r.scheme").alias("scheme"),
            _clean(F.col("r.scheme")).alias("scheme_l"),
            F.col("r.identifier").alias("identifier"),
        )
    )
    doi = _doi_key(F.col("identifier"))
    arxiv = _arxiv_key(F.col("identifier"))
    is_arxiv_doi = (F.col("scheme_l") == "doi") & doi.rlike(arxiv_doi)
    keyed = ids.withColumn(
        "doi_key", _nonempty(F.when((F.col("scheme_l") == "doi") & ~doi.rlike(arxiv_doi), doi))
    ).withColumn(
        "arxiv_key",
        _nonempty(
            F.when(F.col("scheme_l") == "arxiv", arxiv).when(
                is_arxiv_doi, _arxiv_key(F.regexp_extract(doi, arxiv_doi, 1))
            )
        ),
    )
    keyed = keyed.withColumn(
        "evidence",
        F.concat_ws(
            ":",
            F.col("record_doi"),
            F.col("relation"),
            F.col("scheme"),
            F.coalesce(F.col("doi_key"), F.col("arxiv_key")),
        ),
    )
    p = papers.select(
        "paper_key",
        _nonempty(_doi_key(F.col("doi"))).alias("p_doi"),
        _nonempty(_arxiv_key(F.col("arxiv_id"))).alias("p_arxiv"),
    )
    cols = ["paper_key", "repo_full_name", "evidence"]
    by_doi = keyed.filter(F.col("doi_key").isNotNull()).join(p, F.col("doi_key") == F.col("p_doi")).select(*cols)
    by_arxiv = (
        keyed.filter(F.col("arxiv_key").isNotNull()).join(p, F.col("arxiv_key") == F.col("p_arxiv")).select(*cols)
    )
    return _finish(by_doi.unionByName(by_arxiv), "R2")


def r3_links(papers: DataFrame, projects: DataFrame, insts: DataFrame) -> DataFrame:
    """R3 (0.5): имя проекта целым словом в title+abstract (name_in_text) и институт проекта целым словом в аффилиации."""
    pr = projects.select(
        "project_id", F.col("name").alias("project_name"), F.col("repo_full_name").alias("project_repo")
    )
    ins = insts.select("project_id", "institution_name")
    pa = papers.select(
        "paper_key",
        F.concat_ws(" ", F.coalesce(F.col("title"), F.lit("")), F.coalesce(F.col("abstract"), F.lit(""))).alias(
            "haystack"
        ),
        F.explode_outer(F.flatten(F.transform(F.col("authors"), lambda a: a["affiliations"]))).alias("aff"),
    ).filter(F.col("aff").isNotNull())
    found = (
        pa.crossJoin(pr)
        .filter(name_in_text(F.col("haystack"), F.col("project_name")))
        .join(ins, "project_id")
        .filter(whole_word(F.col("aff"), F.col("institution_name")))
        .withColumn("repo_full_name", F.col("project_repo"))
        .withColumn(
            "evidence", F.concat(F.lit("name="), F.col("project_name"), F.lit(";inst="), F.col("institution_name"))
        )
    )
    return _finish(found, "R3")


def split_by_threshold(df: DataFrame, threshold: float = THRESHOLD):
    """(links, review): confidence >= threshold идёт в links, остальное в review."""
    return df.filter(F.col("confidence") >= threshold), df.filter(F.col("confidence") < threshold)
