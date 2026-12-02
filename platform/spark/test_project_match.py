from project_match import keyword_in_text, match_projects

PROJECTS = [
    {"slug": "root", "keywords": ["root", "c++", "hep"], "topics": ["hep-ex", "physics.data-an"]},
    {"slug": "rucio", "keywords": ["rucio", "data management"], "topics": ["cs.dc", "hep-ex"]},
    {"slug": "xrootd", "keywords": ["xrootd", "storage"], "topics": ["cs.dc", "hep-ex"]},
]


def test_repo_link_wins_and_ignores_keywords():
    # the text mentions "storage" (an xrootd keyword), but the only repository cited is ROOT's
    assert match_projects("RNTuple in ROOT", "object storage benchmark", ["root"], PROJECTS) == ["root"]


def test_paper_citing_two_repos_belongs_to_both():
    assert match_projects("t", "a", ["xrootd", "root"], PROJECTS) == ["root", "xrootd"]


def test_keyword_used_without_repo_link():
    assert match_projects("XRootD 5 federated storage", "", [], PROJECTS) == ["xrootd"]


def test_shared_topics_alone_do_not_attach_projects():
    # nothing but generic HEP vocabulary: no keyword of any project matches
    assert match_projects("Detector calibration", "a hep-ex paper about cs.DC", [], PROJECTS) == []


def test_keyword_must_be_a_whole_word():
    assert keyword_in_text("root", "Run the ROOT framework")
    assert not keyword_in_text("root", "root-cause analysis")
    assert not keyword_in_text("root", "the tree is rooted")
    assert keyword_in_text("c++", "written in C++ for speed")
    assert keyword_in_text("data management", "Scientific Data Management at scale")


def test_empty_inputs():
    assert match_projects(None, None, [], PROJECTS) == []
    assert match_projects("t", "a", [], []) == []
