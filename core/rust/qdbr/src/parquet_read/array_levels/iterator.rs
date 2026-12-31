use super::ArrayLevels;
use crate::parquet::error::ParquetResult;

/// Materialize one row of repetition and definition levels at a time.
pub struct LevelsIterator<'a> {
    runs: ArrayLevels<'a>,
    levels: Levels,
    lookahead: Option<(u32, u32)>,
}

impl<'a> LevelsIterator<'a> {
    pub fn try_new(
        num_values: usize,
        max_rep_level: i16,
        max_def_level: i16,
        rep_levels: &'a [u8],
        def_levels: &'a [u8],
    ) -> ParquetResult<Self> {
        Ok(Self {
            runs: ArrayLevels::try_new(
                num_values,
                max_rep_level,
                max_def_level,
                rep_levels,
                def_levels,
            )?,
            levels: Levels::default(),
            lookahead: None,
        })
    }

    pub fn has_lookahead(&self) -> bool {
        self.lookahead.is_some()
    }

    pub fn take_lookahead(&mut self) -> (u32, u32) {
        debug_assert!(self.has_lookahead());
        self.levels.clear();
        self.lookahead.take().unwrap_or((u32::MAX, u32::MAX))
    }

    pub fn set_lookahead(&mut self, rep: u32, def: u32) {
        self.lookahead = Some((rep, def));
    }

    #[inline]
    pub fn next_rep_def(&mut self) -> Option<ParquetResult<(u32, u32)>> {
        let rep = self.runs.reps.next()?;
        let def = self.runs.defs.next()?;
        Some(rep.and_then(|r| def.map(|d| (r, d))))
    }

    pub fn skip_rows(&mut self, n: usize, max_def_level: u32) -> ParquetResult<usize> {
        let mut present = 0;
        let mut count = 0;
        let mut left = n;
        if left > 0 && self.has_lookahead() {
            let (_, def) = self.take_lookahead();
            present = usize::from(def == max_def_level);
            count = self.runs.reps.take_continuations()?;
            left -= 1;
        }
        count += self.runs.reps.skip_rows(left)?;
        Ok(present + self.runs.defs.count_present(count, max_def_level)?)
    }

    pub fn next_levels(&mut self) -> Option<ParquetResult<&Levels>> {
        self.read_levels().transpose()
    }

    fn read_levels(&mut self) -> ParquetResult<Option<&Levels>> {
        self.levels.clear();
        loop {
            if let Some((rep, def)) = self.lookahead.take() {
                self.levels.rep_levels.try_reserve(1)?;
                self.levels.def_levels.try_reserve(1)?;
                self.levels.rep_levels.push(rep);
                self.levels.def_levels.push(def);
            }
            let Some((rep, def)) = self.next_rep_def().transpose()? else {
                return Ok((!self.levels.is_empty()).then_some(&self.levels));
            };
            self.set_lookahead(rep, def);
            if rep == 0 && !self.levels.is_empty() {
                return Ok(Some(&self.levels));
            }
        }
    }
}

#[derive(Default)]
pub struct Levels {
    pub rep_levels: Vec<u32>,
    pub def_levels: Vec<u32>,
}

impl Levels {
    fn is_empty(&self) -> bool {
        self.rep_levels.is_empty()
    }

    fn clear(&mut self) {
        self.rep_levels.clear();
        self.def_levels.clear();
    }
}
