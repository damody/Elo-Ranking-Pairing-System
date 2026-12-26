//! The name other players see. No two players have names that look the same.
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    time::SystemTime,
};
use unicode_normalization::UnicodeNormalization;

/// A Chinese character counts as two.
pub const LONGEST: usize = 16;
pub const SHORTEST: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Problem {
    Length,
    /// Something other than Chinese, Japanese, Korean, English letters, digits, `_-.·` and
    /// single spaces.
    Characters,
    /// On the list of the operator.
    Blocked,
}

/// The name as it will be shown.
pub fn parse(text: &str) -> Result<String, Problem> {
    // Before anything expensive; a name is short in every spelling.
    if text.len() > 400 {
        return Err(Problem::Length);
    }
    // Full-width letters and spaces become ordinary ones.
    let name: String = text.trim().nfkc().collect();
    let name = name.trim();
    if name.contains("  ") || !name.chars().all(|c| c == ' ' || is_mark(c) || is_letter(c)) {
        return Err(Problem::Characters);
    }
    if name.chars().count() < SHORTEST || name.chars().map(width).sum::<usize>() > LONGEST {
        return Err(Problem::Length);
    }
    if !name.chars().any(is_letter) {
        return Err(Problem::Characters);
    }
    Ok(name.to_owned())
}
fn is_mark(c: char) -> bool {
    matches!(c, '_' | '-' | '.' | '·' | '・')
}
fn width(c: char) -> usize {
    if c.is_ascii() || c == '·' {
        1
    } else {
        2
    }
}
/// Only scripts whose look-alikes [`key`] knows; Cyrillic and Greek letters would pass for
/// English ones.
fn is_letter(c: char) -> bool {
    c.is_ascii_alphanumeric()
        || matches!(c,
            '\u{3005}' | '\u{3007}'               // 々〇
            | '\u{3041}'..='\u{3096}'             // Hiragana
            | '\u{30a1}'..='\u{30fa}' | '\u{30fc}' // Katakana
            | '\u{3105}'..='\u{312f}'             // Bopomofo
            | '\u{3400}'..='\u{4dbf}' | '\u{4e00}'..='\u{9fff}' | '\u{20000}'..='\u{323af}'
            | '\u{ac00}'..='\u{d7a3}')
}

/// The same for all names that look the same: case, width and spaces do not count, nor does
/// which of two look-alikes was typed.
pub fn key(name: &str) -> String {
    name.nfkc()
        .flat_map(char::to_lowercase)
        .filter(|c| !c.is_whitespace())
        .map(|c| match c {
            'o' | '〇' => '0',
            'i' | 'l' => '1',
            '・' => '·',
            '一' | 'ー' | '-' => '-',
            'ニ' => '二',
            'ハ' => '八',
            'エ' => '工',
            'カ' => '力',
            'タ' => '夕',
            'ト' => '卜',
            'ロ' => '口',
            'へ' => 'ヘ',
            'べ' => 'ベ',
            'ぺ' => 'ペ',
            'り' => 'リ',
            c => c,
        })
        .collect()
}
/// Also without marks, so that a word cannot be hidden by dots between its letters, and with the
/// letters that some digits are typed for.
fn bare(name: &str) -> String {
    let letters = |c| match c {
        '3' => 'e',
        '4' => 'a',
        '5' => 's',
        '7' => 't',
        c => c,
    };
    key(name)
        .replace(['_', '-', '.', '·'], "")
        .chars()
        .map(letters)
        .collect()
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Lower,
    Upper,
    Chinese,
    Bopomofo,
    Other,
}
fn kind(c: char) -> Kind {
    match c {
        'a'..='z' => Kind::Lower,
        'A'..='Z' => Kind::Upper,
        '\u{3105}'..='\u{312f}' => Kind::Bopomofo,
        c if c.is_alphabetic() => Kind::Chinese,
        _ => Kind::Other,
    }
}
/// The parts of a name that stand on their own: between spaces, marks and digits, where the
/// script changes, and `BigGame` as a whole as well as `Big` and `Game`.
fn parts(name: &str) -> Vec<String> {
    let runs = |together: fn(Kind, Kind) -> bool| {
        let mut runs = vec![String::new()];
        let mut before = Kind::Other;
        for c in name.chars() {
            let now = kind(c);
            if !together(before, now) {
                runs.push(String::new());
            }
            if now != Kind::Other {
                runs.last_mut().expect("never empty").push(c);
            }
            before = now;
        }
        runs
    };
    let mut parts = runs(|a, b| a == b || matches!((a, b), (Kind::Upper, Kind::Lower)));
    parts.extend(runs(|a, b| {
        let latin = |kind| matches!(kind, Kind::Lower | Kind::Upper);
        a == b || (latin(a) && latin(b))
    }));
    parts.retain(|part| !part.is_empty());
    parts.iter().map(|part| bare(part)).collect()
}

/// Words the operator does not want in names: a text file with one per line. `#` starts a
/// comment. A plain word is refused anywhere, `~word` only where it stands on its own (for short
/// words, which are part of harmless ones) and `=word` only as the whole name. Read again
/// whenever it was changed, also when it was not there at first.
#[derive(Default)]
pub struct Blocklist {
    path: Option<PathBuf>,
    changed: Option<SystemTime>,
    words: Words,
}
#[derive(Default)]
struct Words {
    anywhere: Vec<String>,
    alone: HashSet<String>,
    whole: HashSet<String>,
}
impl Blocklist {
    /// Without the file nothing is refused until it is there; `is_empty` tells.
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let mut list = Self {
            path: Some(path.to_path_buf()),
            ..Self::default()
        };
        if path.exists() {
            list.read().map_err(|error| {
                anyhow::anyhow!("the list of blocked names {}: {error}", path.display())
            })?;
        }
        Ok(list)
    }
    pub fn len(&self) -> usize {
        self.words.anywhere.len() + self.words.alone.len() + self.words.whole.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Keeps the old words while the file cannot be read.
    pub fn refresh(&mut self) {
        let Some(path) = &self.path else { return };
        let changed = std::fs::metadata(path)
            .and_then(|file| file.modified())
            .ok();
        if changed == self.changed {
            return;
        }
        match self.read() {
            Ok(()) => tracing::info!(words = self.len(), "the list of blocked names was read"),
            Err(error) => {
                tracing::error!(%error, "the list of blocked names could not be read; the old one stays");
            }
        }
    }
    fn read(&mut self) -> std::io::Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let changed = std::fs::metadata(path)?.modified()?;
        let text = std::fs::read_to_string(path)?;
        let mut words = Words::default();
        for line in text.trim_start_matches('\u{feff}').lines() {
            let line = line.split('#').next().unwrap_or_default().trim();
            let word = bare(line.trim_start_matches(['=', '~']));
            if word.is_empty() {
                continue;
            }
            match line.as_bytes()[0] {
                b'=' => drop(words.whole.insert(word)),
                b'~' => drop(words.alone.insert(word)),
                _ => words.anywhere.push(word),
            }
        }
        (self.words, self.changed) = (words, Some(changed));
        Ok(())
    }
    pub fn check(&self, name: &str) -> Result<(), Problem> {
        let whole = bare(name);
        let words = &self.words;
        let blocked = words.whole.contains(&whole)
            || words.alone.contains(&whole)
            || words.anywhere.iter().any(|word| whole.contains(word))
            || parts(name).iter().any(|part| words.alone.contains(part));
        if blocked {
            Err(Problem::Blocked)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_that_look_the_same_have_the_same_key() {
        for (one, other) in [
            ("Tamako", "tAMAKO"),
            ("Tamako", "Ｔａｍａｋｏ"),
            ("Tamako", " Tamako　"),
            ("Tama ko", "Tamako"),
            ("BILL", "BlLL"),
            ("O2", "02"),
            ("玉子・一", "玉子･ー"),
            ("カイ", "力イ"),
            ("ガンダム", "ｶﾞﾝﾀﾞﾑ"),
        ] {
            assert_eq!(
                key(&parse(one).unwrap()),
                key(&parse(other).unwrap()),
                "{one} {other}"
            );
        }
        for (one, other) in [
            ("玉子", "王子"),
            ("Date1", "Date2"),
            ("か", "が"),
            ("A_B", "AB"),
        ] {
            assert_ne!(key(one), key(other));
        }
    }
    #[test]
    fn a_name_is_short_and_of_known_letters() {
        for (text, name) in [
            ("  玉子  ", "玉子"),
            ("Ａｂ　Ｃ", "Ab C"),
            ("一二三四五六七八", "一二三四五六七八"),
            ("abcdefghijklmnop", "abcdefghijklmnop"),
            ("だて・政宗", "だて・政宗"),
            ("한글", "한글"),
        ] {
            assert_eq!(parse(text).as_deref(), Ok(name));
        }
        for text in [
            "",
            " ",
            "a",
            "一二三四五六七八九",
            "abcdefghijklmnopq",
            &"a".repeat(500),
        ] {
            assert_eq!(parse(text), Err(Problem::Length), "{text}");
        }
        // Cyrillic a, a zero-width space, right-to-left override, an emoji, accents, only marks.
        for text in [
            "T\u{430}mako",
            "玉\u{200b}子",
            "玉\u{202e}子",
            "玉子😀",
            "te\u{301}st",
            "a  b",
            "...",
            "a\nb",
            "玉子<b>",
        ] {
            assert_eq!(parse(text), Err(Problem::Characters), "{text:?}");
        }
    }
    #[test]
    fn the_list_of_the_operator_can_change_at_any_time() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("blocked.txt");
        assert!(
            Blocklist::open(folder.path()).is_err(),
            "a folder is no list"
        );
        let mut late = Blocklist::open(&path).unwrap();
        assert!(late.is_empty() && late.check("turnip").is_ok());
        std::fs::write(
            &path,
            "\u{feff}# words\r\nTurnip  # a vegetable\r\n=Ham\r\n大頭菜\r\n\r\n",
        )
        .unwrap();
        let mut list = Blocklist::open(&path).unwrap();
        late.refresh();
        assert_eq!(late.check("turnip"), Err(Problem::Blocked), "it came later");
        assert_eq!(list.len(), 3);
        for bad in [
            "turnip",
            "xxTURN1Pxx",
            "T.u.r.n.i.p",
            "Tur nip",
            "ham",
            "H-a-m",
            "我是大頭菜",
            "大・頭・菜",
        ] {
            assert_eq!(list.check(bad), Err(Problem::Blocked), "{bad}");
        }
        assert_eq!(list.check("Hamster"), Ok(()));
        std::fs::remove_file(&path).unwrap();
        list.refresh();
        assert_eq!(list.len(), 3, "the old words stay");
        std::fs::write(&path, "cabbage").unwrap();
        list.changed = None; // A second write within the clock's step.
        list.refresh();
        assert_eq!(
            (list.check("turnip"), list.check("Cabbage")),
            (Ok(()), Err(Problem::Blocked))
        );
    }
    #[test]
    fn a_short_word_is_only_refused_on_its_own() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("blocked.txt");
        std::fs::write(&path, "~Ham\n~菜\n~ㄘㄞ\nturnip\n").unwrap();
        let list = Blocklist::open(&path).unwrap();
        for bad in [
            "Ham",
            "HAM",
            "Ｈａｍ",
            "H.a.m",
            "H4M",
            "ham99",
            "xX_ham_Xx",
            "BigHam",
            "HamGod",
            "ham玉子",
            "玉子Ham",
            "菜",
            "菜 玉子",
            "菜123",
            "Ab菜",
            "ㄘㄞ玉子",
            "TURN1P",
            "7urn1p",
        ] {
            assert_eq!(
                list.check(&parse(bad).unwrap_or(bad.into())),
                Err(Problem::Blocked),
                "{bad}"
            );
        }
        for good in [
            "Hamster",
            "Graham",
            "BigHamster",
            "野菜",
            "菜菜子",
            "ㄍㄘㄞ",
            "玉子123",
        ] {
            assert_eq!(list.check(good), Ok(()), "{good}");
        }
    }
}
