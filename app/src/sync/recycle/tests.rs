use super::*;

#[test]
fn offline_undo_ends_at_the_first_send_claim() {
    for phase in [RecyclePhase::Queued, RecyclePhase::LocalRecycled] {
        assert!(phase.can_undo());
    }
    for phase in [
        RecyclePhase::Sending,
        RecyclePhase::Checking,
        RecyclePhase::Recycled,
        RecyclePhase::RestoreSending,
        RecyclePhase::Restored,
        RecyclePhase::Cancelled,
        RecyclePhase::Conflict,
    ] {
        assert!(!phase.can_undo());
    }
}

#[test]
fn cloud_capability_requires_all_verified_operations() {
    assert!(!RecycleCapabilities::default().cloud_ready());
    for capabilities in [
        RecycleCapabilities {
            recycle: true,
            lookup: false,
            restore: true,
            read: true,
        },
        RecycleCapabilities {
            recycle: true,
            lookup: true,
            restore: false,
            read: true,
        },
        RecycleCapabilities {
            recycle: false,
            lookup: true,
            restore: true,
            read: true,
        },
    ] {
        assert!(!capabilities.cloud_ready());
    }
    assert!(RecycleCapabilities {
        recycle: true,
        lookup: true,
        restore: true,
        read: false
    }
    .cloud_ready());
}
