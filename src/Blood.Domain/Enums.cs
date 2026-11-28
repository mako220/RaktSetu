namespace Blood.Domain;

public enum BloodComponent
{
    WholeBlood,
    RedCells,
    Platelets,
    Plasma
}

public enum UrgencyLevel
{
    Critical,
    High,
    Routine
}

public enum UnitStatus
{
    Available,
    Reserved,
    Used,
    Expired
}

public enum RequestStatus
{
    Open,
    Matching,
    PartiallyFulfilled,
    Fulfilled,
    Cancelled,
    Expired
}

public enum MatchStatus
{
    Pending,
    Confirmed,
    Completed,
    Cancelled,
    Declined
}

public enum MatchSource
{
    Bank,
    Donor
}
