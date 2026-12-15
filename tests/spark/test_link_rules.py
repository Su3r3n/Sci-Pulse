"""link_rules.py по контракту (docs/plans/wave2-s4-spec-part2.md, раздел 1 и раздел 7 «R1/R2/R3/split»).

    CONF = {"R1": 0.9, "R2": 0.95, "R3": 0.5}, THRESHOLD = 0.7, RULES = ("R1", "R2", "R3").
    r1_links(papers, repos), r2_links(papers, software), r3_links(papers, projects, insts)
      -> [paper_key, repo_full_name, rule, confidence, evidence], одна строка на (paper_key, repo_full_name, rule),
         при нескольких совпадениях минимальная evidence; repo_full_name = lower(trim()).
    split_by_threshold(df, threshold=0.7) -> (links_df, review_df), 0.7 включительно в links.

Тесты на мини-DataFrame, без I/O. Сессия Spark из tests/spark/conftest.py (без Iceberg jar пропускаются).
"""

import importlib

import pytest

pytest.importorskip("pyspark")

OUT_COLUMNS = {"paper_key", "repo_full_name", "rule", "confidence", "evidence"}

PAPERS = (
    "paper_key string, doi string, arxiv_id string, title string, abstract string, comments string, "
    "journal_ref string, links array<struct<url:string,kind:string>>, "
    "authors array<struct<name:string,orcid:string,affiliations:array<string>>>"
)
REPOS = "repo_full_name string, project_slug string"
SOFTWARE = (
    "record_doi string, concept_doi string, version string, title string, published_at timestamp, "
    "related_identifiers array<struct<relation:string,scheme:string,identifier:string>>, repo_full_name string"
)
PROJECTS = "project_id long, project_slug string, name string, repo_full_name string"
INSTS = "project_id long, institution_name string"


@pytest.fixture(scope="module")
def lr():
    return importlib.import_module("link_rules")


def paper(key, doi=None, arxiv_id=None, title=None, abstract=None, comments=None, journal_ref=None, links=None,
          affs=None):
    authors = None if affs is None else [("A. Author", None, list(a)) for a in affs]
    return (key, doi, arxiv_id, title, abstract, comments, journal_ref, links, authors)


def rows(df):
    return sorted((r["paper_key"], r["repo_full_name"], r["rule"]) for r in df.collect())


def by_key(df):
    return {(r["paper_key"], r["repo_full_name"], r["rule"]): r for r in df.collect()}


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------


def test_constants(lr):
    assert lr.CONF == {"R1": 0.9, "R2": 0.95, "R3": 0.5}
    assert lr.THRESHOLD == 0.7
    assert tuple(lr.RULES) == ("R1", "R2", "R3")


# ---------------------------------------------------------------------------
# R1: github.com/<owner>/<name> in comments, journal_ref, abstract, links[].url; only registry repos
# ---------------------------------------------------------------------------


@pytest.fixture
def repos(spark):
    # Регистр в реестре другой: сравнение без учёта регистра.
    return spark.createDataFrame(
        [("Root-Project/root", "root"), ("scikit-hep/awkward", "awkward"), ("cms-sw/cmssw", "cmssw")], REPOS)


def _r1(lr, spark, repos, papers):
    return lr.r1_links(spark.createDataFrame(papers, PAPERS), repos)


def test_r1_output_columns_and_confidence(lr, spark, repos):
    out = _r1(lr, spark, repos, [paper("p1", comments="Code: https://github.com/root-project/root")])
    assert set(out.columns) == OUT_COLUMNS
    r = out.collect()
    assert len(r) == 1
    assert (r[0]["paper_key"], r[0]["repo_full_name"], r[0]["rule"]) == ("p1", "root-project/root", "R1")
    assert r[0]["confidence"] == pytest.approx(0.9)
    assert r[0]["evidence"] == "comments:github.com/root-project/root"


def test_r1_scheme_www_case_and_git_suffix_normalized(lr, spark, repos):
    out = _r1(lr, spark, repos, [paper("p1", comments="see https://www.GitHub.com/Root-Project/ROOT.git for code")])
    assert rows(out) == [("p1", "root-project/root", "R1")]
    assert out.collect()[0]["evidence"].startswith("comments:")


def test_r1_tree_path_and_trailing_dot(lr, spark, repos):
    out = _r1(lr, spark, repos, [
        paper("p1", abstract="Source: github.com/root-project/root/tree/v6-30/README and more."),
        paper("p2", abstract="Implemented in github.com/scikit-hep/awkward."),
        paper("p3", abstract="See https://github.com/cms-sw/cmssw/blob/master/x.py#L10 or ?tab=readme"),
    ])
    assert rows(out) == [("p1", "root-project/root", "R1"), ("p2", "scikit-hep/awkward", "R1"),
                         ("p3", "cms-sw/cmssw", "R1")]
    ev = by_key(out)
    assert ev[("p1", "root-project/root", "R1")]["evidence"] == "abstract:github.com/root-project/root"
    assert ev[("p2", "scikit-hep/awkward", "R1")]["evidence"] == "abstract:github.com/scikit-hep/awkward"


def test_r1_links_url_and_journal_ref(lr, spark, repos):
    out = _r1(lr, spark, repos, [
        paper("p1", links=[("https://doi.org/10.1/x", "doi"), ("https://github.com/scikit-hep/awkward", "repo")]),
        paper("p2", journal_ref="Proc. CHEP, code at github.com/cms-sw/cmssw"),
    ])
    ev = by_key(out)
    assert set(ev) == {("p1", "scikit-hep/awkward", "R1"), ("p2", "cms-sw/cmssw", "R1")}
    assert ev[("p1", "scikit-hep/awkward", "R1")]["evidence"] == "links:github.com/scikit-hep/awkward"
    assert ev[("p2", "cms-sw/cmssw", "R1")]["evidence"] == "journal_ref:github.com/cms-sw/cmssw"


def test_r1_two_mentions_of_one_repo_give_one_row_with_min_evidence(lr, spark, repos):
    out = _r1(lr, spark, repos, [paper(
        "p1", comments="github.com/root-project/root", abstract="https://github.com/root-project/root/",
        links=[("https://github.com/root-project/root", "repo")])])
    r = out.collect()
    assert len(r) == 1
    # min("abstract:…", "comments:…", "links:…") = "abstract:…"
    assert r[0]["evidence"] == "abstract:github.com/root-project/root"


def test_r1_repo_not_in_registry_is_not_linked(lr, spark, repos):
    out = _r1(lr, spark, repos, [paper("p1", comments="https://github.com/someone/else")])
    assert out.count() == 0


def test_r1_gitlab_and_one_segment_do_not_match(lr, spark, repos):
    out = _r1(lr, spark, repos, [
        paper("p1", comments="https://gitlab.com/root-project/root"),
        paper("p2", abstract="org page github.com/root-project only"),
    ])
    assert out.count() == 0


def test_r1_empty_and_null_fields_and_empty_key(lr, spark, repos):
    out = _r1(lr, spark, repos, [
        paper("p1", comments="", journal_ref="", abstract="", links=[]),
        paper("p2"),
        paper("p3", links=[(None, None)]),
        paper("", comments="github.com/root-project/root"),
        paper(None, comments="github.com/root-project/root"),
    ])
    assert out.count() == 0


def test_r1_empty_registry_gives_no_rows(lr, spark):
    out = _r1(lr, spark, spark.createDataFrame([], REPOS), [paper("p1", comments="github.com/root-project/root")])
    assert out.count() == 0


# ---------------------------------------------------------------------------
# R2: Zenodo related_identifiers (doi / arxiv) -> paper doi / arxiv_id
# ---------------------------------------------------------------------------


def _sw(record_doi, related, repo):
    return (record_doi, None, "1.0", "sw", None, related, repo)


def _r2(lr, spark, papers, software):
    return lr.r2_links(spark.createDataFrame(papers, PAPERS), spark.createDataFrame(software, SOFTWARE))


def test_r2_doi_match_case_and_prefix(lr, spark):
    out = _r2(lr, spark, [paper("p1", doi="10.1234/ABC.5")],
              [_sw("10.5281/zenodo.2", [("isSupplementTo", "DOI", "https://doi.org/10.1234/abc.5")], " Scikit-HEP/Awkward ")])
    assert set(out.columns) == OUT_COLUMNS
    r = out.collect()
    assert len(r) == 1
    assert (r[0]["paper_key"], r[0]["repo_full_name"], r[0]["rule"]) == ("p1", "scikit-hep/awkward", "R2")
    assert r[0]["confidence"] == pytest.approx(0.95)
    # Формат evidence: "<record_doi>:<relation>:<scheme>:<identifier>" (identifier как в записи или нормализованный).
    assert r[0]["evidence"].lower().startswith("10.5281/zenodo.2:issupplementto:doi:")
    assert "10.1234/abc.5" in r[0]["evidence"].lower()


def test_r2_doi_prefix_variants(lr, spark):
    out = _r2(lr, spark, [paper("p1", doi="10.1234/x"), paper("p2", doi="10.1234/y")], [
        _sw("10.5281/zenodo.3", [("cites", "doi", "doi:10.1234/X")], "a/b"),
        _sw("10.5281/zenodo.4", [("cites", "doi", "http://dx.doi.org/10.1234/y ")], "c/d"),
    ])
    assert rows(out) == [("p1", "a/b", "R2"), ("p2", "c/d", "R2")]


def test_r2_arxiv_with_version_and_prefix(lr, spark):
    out = _r2(lr, spark, [paper("p1", arxiv_id="2301.01234")],
              [_sw("10.5281/zenodo.5", [("isSupplementTo", "arxiv", "arXiv:2301.01234v2")], "root-project/root")])
    r = out.collect()
    assert rows(out) == [("p1", "root-project/root", "R2")]
    assert r[0]["evidence"].startswith("10.5281/zenodo.5:isSupplementTo:arxiv:")
    assert "2301.01234" in r[0]["evidence"]


def test_r2_arxiv_abs_url_and_arxiv_doi(lr, spark):
    out = _r2(lr, spark, [paper("p1", arxiv_id="2301.01234"), paper("p2", arxiv_id="2302.00001")], [
        _sw("10.5281/zenodo.6", [("isSupplementTo", "doi", "10.48550/arXiv.2301.01234")], "a/b"),
        _sw("10.5281/zenodo.7", [("references", "arXiv", "https://arxiv.org/abs/2302.00001v3")], "c/d"),
    ])
    assert rows(out) == [("p1", "a/b", "R2"), ("p2", "c/d", "R2")]


def test_r2_empty_arxiv_and_doi_do_not_glue(lr, spark):
    out = _r2(lr, spark, [paper("p1", doi="", arxiv_id=""), paper("p2", doi=None, arxiv_id=None)], [
        _sw("10.5281/zenodo.8", [("isSupplementTo", "arxiv", ""), ("isSupplementTo", "doi", "")], "a/b"),
        _sw("10.5281/zenodo.9", [("isSupplementTo", "arxiv", None), ("isSupplementTo", "doi", None)], "c/d"),
    ])
    assert out.count() == 0


def test_r2_url_scheme_is_ignored(lr, spark):
    out = _r2(lr, spark, [paper("p1", doi="10.1234/abc")],
              [_sw("10.5281/zenodo.10", [("isSupplementTo", "url", "https://doi.org/10.1234/abc")], "a/b")])
    assert out.count() == 0


def test_r2_record_without_repo_is_ignored(lr, spark):
    out = _r2(lr, spark, [paper("p1", doi="10.1234/abc")], [
        _sw("10.5281/zenodo.11", [("isSupplementTo", "doi", "10.1234/abc")], None),
        _sw("10.5281/zenodo.12", [("isSupplementTo", "doi", "10.1234/abc")], ""),
    ])
    assert out.count() == 0


def test_r2_other_doi_does_not_match(lr, spark):
    out = _r2(lr, spark, [paper("p1", doi="10.1234/abc", arxiv_id="2301.01234")], [
        _sw("10.5281/zenodo.13", [("isSupplementTo", "doi", "10.1234/abcd")], "a/b"),
        _sw("10.5281/zenodo.14", [("isSupplementTo", "arxiv", "2301.01235")], "a/b"),
    ])
    assert out.count() == 0


def test_r2_two_identifiers_same_pair_give_one_row(lr, spark):
    out = _r2(lr, spark, [paper("p1", doi="10.1234/abc", arxiv_id="2301.01234")], [
        _sw("10.5281/zenodo.21", [("isSupplementTo", "doi", "10.1234/abc"), ("isSupplementTo", "arxiv", "2301.01234")],
            "a/b"),
    ])
    r = out.collect()
    assert len(r) == 1
    assert r[0]["evidence"] == min("10.5281/zenodo.21:isSupplementTo:doi:10.1234/abc",
                                   "10.5281/zenodo.21:isSupplementTo:arxiv:2301.01234")


# ---------------------------------------------------------------------------
# R3: project name as a whole word in title+abstract AND institution of that project in affiliations
# ---------------------------------------------------------------------------


@pytest.fixture
def registry(spark):
    projects = spark.createDataFrame(
        [(1, "root", "ROOT", "Root-Project/ROOT"), (2, "awkward", "Awkward", "scikit-hep/awkward")], PROJECTS)
    insts = spark.createDataFrame([(1, "CERN"), (2, "Princeton University")], INSTS)
    return projects, insts


def _r3(lr, spark, registry, papers):
    projects, insts = registry
    return lr.r3_links(spark.createDataFrame(papers, PAPERS), projects, insts)


def test_r3_name_in_title_and_institution_in_affiliation(lr, spark, registry):
    out = _r3(lr, spark, registry, [paper("p1", title="Fitting with ROOT at scale", affs=[["CERN, Geneva"]])])
    assert set(out.columns) == OUT_COLUMNS
    r = out.collect()
    assert len(r) == 1
    assert (r[0]["paper_key"], r[0]["repo_full_name"], r[0]["rule"]) == ("p1", "root-project/root", "R3")
    assert r[0]["confidence"] == pytest.approx(0.5)
    assert r[0]["evidence"] == "name=ROOT;inst=CERN"


def test_r3_name_in_abstract_only(lr, spark, registry):
    out = _r3(lr, spark, registry, [paper(
        "p2", title="Columnar analysis", abstract="We use Awkward arrays.",
        affs=[["Dept. of Physics"], ["Princeton University, NJ"]])])
    assert rows(out) == [("p2", "scikit-hep/awkward", "R3")]


def test_r3_case_insensitive_for_mixed_case_name(lr, spark, registry):
    out = _r3(lr, spark, registry, [paper("p3", title="AWKWARD arrays", affs=[["princeton university"]])])
    assert rows(out) == [("p3", "scikit-hep/awkward", "R3")]


def test_r3_all_caps_name_is_case_sensitive(lr, spark, registry):
    """H3, решение владельца 2026-12-15: ROOT (только заглавные) не находит «square root», «Root Mean Square»."""
    out = _r3(lr, spark, registry, [
        paper("p1", title="Scaling as the square root of the size", affs=[["CERN"]]),
        paper("p2", title="Reconstruction", abstract="Root Mean Square Error drops", affs=[["CERN"]]),
        paper("p3", title="root histograms", affs=[["CERN"]]),
        paper("p4", title="Convertible to ROOT /RooFit", affs=[["cern"]]),
    ])
    assert rows(out) == [("p4", "root-project/root", "R3")]


def test_r3_root_cause_and_rooted_do_not_match(lr, spark, registry):
    out = _r3(lr, spark, registry, [
        paper("p1", title="A root-cause analysis", affs=[["CERN"]]),
        paper("p2", title="Rooted trees", abstract="rooted graphs", affs=[["CERN"]]),
    ])
    assert out.count() == 0


def test_r3_affiliation_of_other_project_does_not_match(lr, spark, registry):
    out = _r3(lr, spark, registry, [paper("p1", title="ROOT based study", affs=[["Princeton University"]])])
    assert out.count() == 0


def test_r3_affiliation_without_name_does_not_match(lr, spark, registry):
    out = _r3(lr, spark, registry, [paper("p1", title="Detector calibration", abstract="none", affs=[["CERN"]])])
    assert out.count() == 0


def test_r3_no_authors_or_affiliations(lr, spark, registry):
    out = _r3(lr, spark, registry, [
        paper("p1", title="ROOT study"),
        paper("p2", title="ROOT study", affs=[]),
        paper("p3", title="ROOT study", affs=[[]]),
    ])
    assert out.count() == 0


def test_r3_institution_only_as_whole_word(lr, spark, registry):
    out = _r3(lr, spark, registry, [paper("p1", title="ROOT study", affs=[["CERNE Laboratory"]])])
    assert out.count() == 0


def test_r3_project_without_institutions_gives_nothing(lr, spark, registry):
    projects, _ = registry
    out = lr.r3_links(spark.createDataFrame([paper("p1", title="ROOT study", affs=[["CERN"]])], PAPERS), projects,
                      spark.createDataFrame([], INSTS))
    assert out.count() == 0


# ---------------------------------------------------------------------------
# split_by_threshold
# ---------------------------------------------------------------------------

LINKS = "paper_key string, repo_full_name string, rule string, confidence double, evidence string"


def test_split_threshold_inclusive(lr, spark):
    df = spark.createDataFrame([
        ("p1", "a/b", "R1", 0.7, "e1"), ("p2", "a/b", "R1", 0.69, "e2"),
        ("p3", "a/b", "R2", 0.95, "e3"), ("p4", "a/b", "R3", 0.5, "e4"),
    ], LINKS)
    links, review = lr.split_by_threshold(df)
    assert sorted(r["paper_key"] for r in links.collect()) == ["p1", "p3"]
    assert sorted(r["paper_key"] for r in review.collect()) == ["p2", "p4"]


def test_split_custom_threshold_and_deterministic(lr, spark):
    df = spark.createDataFrame([("p1", "a/b", "R1", 0.9, "e1"), ("p2", "a/b", "R3", 0.5, "e2")], LINKS)
    links, review = lr.split_by_threshold(df, threshold=0.5)
    assert links.count() == 2 and review.count() == 0
    first = [sorted(map(tuple, d.collect())) for d in lr.split_by_threshold(df)]
    second = [sorted(map(tuple, d.collect())) for d in lr.split_by_threshold(df)]
    assert first == second
    assert first[0] == [("p1", "a/b", "R1", 0.9, "e1")] and first[1] == [("p2", "a/b", "R3", 0.5, "e2")]
