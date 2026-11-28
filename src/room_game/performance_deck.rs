use super::{Player, TransitionError};
use crate::state::{ArchivedEntry, Slide};

const FRAMING_SLIDES: usize = 3;
const SEGMENT_SLIDES: usize = 3;

/// The finalized slides and their cursor for one round.
#[derive(Clone, Debug)]
pub(super) struct PerformanceDeck {
    slides: Vec<Slide>,
    index: usize,
}

pub(super) struct CurrentSlide<'a> {
    pub(super) index: usize,
    pub(super) total: usize,
    pub(super) slide: &'a Slide,
    pub(super) controller: Option<&'a str>,
}

pub(super) enum SlideMove {
    Next,
    Previous,
    Goto(usize),
}

impl PerformanceDeck {
    /// Mirror the original game.php carousel, in roster order.
    pub(super) fn new(entries: &[ArchivedEntry]) -> Self {
        let projected_total = projected_length(entries.iter().map(|entry| entry.prompts.len()));
        let mut slides = Vec::with_capacity(projected_total);
        slides.push(Slide::Rules);

        for (index, entry) in entries.iter().enumerate() {
            let presenter = entry.partner.as_deref().unwrap_or_default();
            slides.push(Slide::PresenterIntro {
                presenter: presenter.to_owned(),
                teleprompter: entry.name.clone(),
                first: index == 0,
            });
            slides.push(Slide::Greeting {
                presenter: presenter.to_owned(),
            });

            for (index, prompt) in entry.prompts.iter().enumerate() {
                let response = entry
                    .responses
                    .get(index)
                    .map(String::as_str)
                    .unwrap_or_default();
                slides.push(Slide::Script {
                    reader: presenter.to_owned(),
                    text: format!("{prompt}{response}"),
                });
            }

            slides.push(Slide::Signoff {
                presenter: presenter.to_owned(),
                text: entry.signoff.clone(),
            });
        }

        slides.push(Slide::Credits);
        slides.push(Slide::Blank);
        debug_assert_eq!(slides.len(), projected_total);
        Self { slides, index: 0 }
    }

    pub(super) fn current(&self) -> CurrentSlide<'_> {
        let slide = &self.slides[self.index];
        let controller = match slide {
            // The first presenter can start the show from Rules.
            Slide::Rules => self.slides.get(1).and_then(slide_controller),
            other => slide_controller(other),
        };
        CurrentSlide {
            index: self.index,
            total: self.slides.len(),
            slide,
            controller,
        }
    }

    pub(super) fn navigate(
        &mut self,
        movement: SlideMove,
    ) -> Result<CurrentSlide<'_>, TransitionError> {
        self.index = match movement {
            SlideMove::Next => (self.index + 1).min(self.slides.len() - 1),
            SlideMove::Previous => self.index.saturating_sub(1),
            SlideMove::Goto(index) if index < self.slides.len() => index,
            SlideMove::Goto(index) => return Err(TransitionError::SlideOutOfRange(index)),
        };
        Ok(self.current())
    }
}

/// Rules, credits and blank frame one intro, greeting and sign-off per player,
/// plus one script slide per assigned prompt.
pub(super) fn projected_length(prompt_counts: impl Iterator<Item = usize>) -> usize {
    FRAMING_SLIDES
        + prompt_counts
            .map(|count| SEGMENT_SLIDES + count)
            .sum::<usize>()
}

pub(super) fn projected_controller(players: &[Player]) -> Option<&str> {
    players
        .first()
        .map(|player| player.partner.as_deref().unwrap_or_default())
}

fn slide_controller(slide: &Slide) -> Option<&str> {
    match slide {
        Slide::Script { reader, .. } => Some(reader),
        Slide::Greeting { presenter }
        | Slide::Signoff { presenter, .. }
        | Slide::PresenterIntro { presenter, .. } => Some(presenter),
        Slide::Rules | Slide::Credits | Slide::Blank => None,
    }
}
