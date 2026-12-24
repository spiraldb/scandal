//! Run the full storage sweep and isolate the native split limit on delayed reads.
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use tempfile::NamedTempFile;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::OpenOptionsSessionExt;
use vortex_io::VortexReadAt;
use vortex_io::runtime::Handle;
use vortex_io::session::RuntimeSessionExt;
use vortex_io::std_file::FileReadAt;

use super::super::{make_session, write_file};
use super::{Case, Fixture, Reader, Tier, Zones};

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Run {
    Physical,
    NativeSplits,
    HardCeiling,
}

impl Run {
    fn readers(self, trial: usize) -> Vec<Reader> {
        let mut readers = match self {
            Self::Physical => vec![Reader::Native, Reader::Scandal],
            Self::NativeSplits => vec![Reader::Native, Reader::Scandal, Reader::Uncapped],
            Self::HardCeiling => vec![Reader::Scandal],
        };
        // Cover all six permutations of three readers over six trials.
        if self == Self::NativeSplits {
            readers.rotate_left(trial % 3);
        }
        if trial % 2 == 1 {
            readers.reverse();
        }
        readers
    }
    pub(super) async fn matrix(self, workers: usize, trials: usize) -> VortexResult<()> {
        let session =
            make_session(Handle::find().ok_or_else(|| vortex_err!("enable vortex-io/tokio"))?);
        for cuts in [[2, 3], [4, 3]] {
            if cuts[0] == 4 && (workers != 4 || self != Self::Physical) {
                continue;
            }
            let buffer = write_file(&session, cuts).await?;
            let mut local = NamedTempFile::new()?;
            local.write_all(buffer.as_slice())?;
            local.as_file().sync_all()?;
            let size = buffer.len() as u64;
            let file = session.open_options().open_buffer(buffer.clone())?;
            let footer = file.footer();
            // Warming is explicit benchmark setup. Ordinary footer
            // opening does not fetch optional zone-map segments.
            let mut warm_segments = Zones::default();
            for field in footer.layout().children()? {
                if let Some(stats) = field.slot(1)? {
                    for id in stats.segment_ids() {
                        warm_segments
                            .0
                            .insert(*id, file.segment_source().request(id).await?);
                    }
                }
            }
            assert_eq!(warm_segments.0.len(), 2);
            for tier in [Tier::Resident, Tier::Local, Tier::Delayed] {
                if self != Self::Physical && tier != Tier::Delayed {
                    continue;
                }
                let source: Arc<dyn VortexReadAt> = if tier == Tier::Local {
                    Arc::new(FileReadAt::open(local.path(), session.handle())?)
                } else {
                    Arc::new(buffer.clone())
                };
                for warm in [false, true] {
                    if self == Self::HardCeiling && warm {
                        continue;
                    }
                    let zones = if warm {
                        Zones(warm_segments.0.clone())
                    } else {
                        Zones::default()
                    };
                    let fixture = Fixture {
                        session: session.clone(),
                        footer: footer.clone(),
                        zones: Arc::new(zones),
                        cuts,
                        source: Arc::clone(&source),
                        size,
                        tier,
                        workers,
                    };
                    let cases: &[Case] = if self == Self::HardCeiling {
                        &[Case::HardCeiling]
                    } else if self == Self::NativeSplits {
                        &[Case::Default, Case::Tight]
                    } else if cuts[0] == 4 {
                        &[Case::ZoneCut][..]
                    } else if workers == 4 {
                        &[Case::Default, Case::Tight, Case::Target256, Case::Unbatched]
                    } else {
                        &[Case::Default, Case::Tight]
                    };
                    for trial in 0..trials {
                        for &case in cases {
                            for reader in self.readers(trial) {
                                tokio::time::timeout(
                                    Duration::from_secs(15),
                                    fixture.run(case, reader, trial),
                                )
                                .await
                                .map_err(|_| {
                                    vortex_err!("stalled {reader:?} {tier:?} {case:?} {workers}")
                                })??;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
