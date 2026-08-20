use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkOrderPhoto {
    pub object_key: String,
    pub captured_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DispatchStatus {
    Assigned,
    EnRoute,
    OnSite,
    FollowUpRequired,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TechnicianFollowUp {
    pub technician_id: String,
    pub action: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FieldServiceJob {
    pub work_order_id: String,
    pub photos: Vec<WorkOrderPhoto>,
    pub dispatch_status: DispatchStatus,
    pub technician_follow_up: TechnicianFollowUp,
    pub failed_attempts: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeadLetterJob {
    pub queue_kind: String,
    pub reason: String,
    pub job: FieldServiceJob,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureDecision {
    Retry,
    DeadLetter(DeadLetterJob),
}

pub fn decide_failure(mut job: FieldServiceJob, max_attempts: u8) -> FailureDecision {
    job.failed_attempts = job.failed_attempts.saturating_add(1);
    if job.failed_attempts < max_attempts {
        return FailureDecision::Retry;
    }

    job.dispatch_status = DispatchStatus::FollowUpRequired;
    FailureDecision::DeadLetter(DeadLetterJob {
        queue_kind: "dead_letter".to_owned(),
        reason: "field_job_attempts_exhausted".to_owned(),
        job,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed_job(attempts: u8) -> FieldServiceJob {
        FieldServiceJob {
            work_order_id: "wo-1842".to_owned(),
            photos: vec![WorkOrderPhoto {
                object_key: "work-orders/wo-1842/meter.jpg".to_owned(),
                captured_at: "2026-08-13T05:20:00Z".to_owned(),
            }],
            dispatch_status: DispatchStatus::OnSite,
            technician_follow_up: TechnicianFollowUp {
                technician_id: "tech-27".to_owned(),
                action: "review meter photo and call customer".to_owned(),
            },
            failed_attempts: attempts,
        }
    }

    #[test]
    fn third_failure_moves_work_order_to_dead_letter_follow_up() {
        let decision = decide_failure(failed_job(2), 3);

        let FailureDecision::DeadLetter(dead_letter) = decision else {
            panic!("expected dead-letter decision");
        };
        assert_eq!(dead_letter.queue_kind, "dead_letter");
        assert_eq!(dead_letter.job.failed_attempts, 3);
        assert_eq!(
            dead_letter.job.dispatch_status,
            DispatchStatus::FollowUpRequired
        );
        assert_eq!(dead_letter.job.photos.len(), 1);
        assert_eq!(
            dead_letter.job.technician_follow_up.technician_id,
            "tech-27"
        );
    }
}
