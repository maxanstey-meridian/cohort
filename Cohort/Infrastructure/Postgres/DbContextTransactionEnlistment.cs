using Microsoft.EntityFrameworkCore;

namespace Cohort.Infrastructure.Postgres;

/// <summary>
/// Temporarily enlists the host <c>DbContext</c> into Cohort's active
/// <see cref="PostgresUnitOfWork"/> transaction so host retirement steps can call
/// <c>SaveChangesAsync</c> (for example, writing outbox messages) atomically with the retiring
/// batch.
/// </summary>
internal sealed class DbContextTransactionEnlistment : IAsyncDisposable
{
    private readonly DbContext _dbContext;
    private readonly bool _enlisted;
    private readonly bool _disabledAutoTransaction;
    private readonly AutoTransactionBehavior _previousAutoTransactionBehavior;
    private bool _disposed;

    private DbContextTransactionEnlistment(
        DbContext dbContext,
        bool enlisted,
        bool disabledAutoTransaction,
        AutoTransactionBehavior previousAutoTransactionBehavior
    )
    {
        _dbContext = dbContext;
        _enlisted = enlisted;
        _disabledAutoTransaction = disabledAutoTransaction;
        _previousAutoTransactionBehavior = previousAutoTransactionBehavior;
    }

    public static async Task<DbContextTransactionEnlistment> EnlistAsync(
        DbContext dbContext,
        PostgresUnitOfWork unitOfWork,
        bool disableAutoTransactionForRawCallerTx,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(unitOfWork);

        var enlisted =
            dbContext.Database.CurrentTransaction is null && unitOfWork.Transaction is not null;
        var disabledAutoTransaction =
            disableAutoTransactionForRawCallerTx
            && !enlisted
            && unitOfWork.HasCallerTransaction
            && dbContext.Database.CurrentTransaction is null;
        var previousAutoTransactionBehavior = dbContext.Database.AutoTransactionBehavior;

        if (enlisted)
        {
            await dbContext
                .Database.UseTransactionAsync(unitOfWork.Transaction, cancellationToken)
                .ConfigureAwait(false);
        }
        else if (disabledAutoTransaction)
        {
            // When the caller opened a raw NpgsqlTransaction directly on the connection, EF Core's
            // default AutoTransactionBehavior.WhenNeeded tries to begin a nested transaction on
            // SaveChangesAsync and throws; disabling it lets commands run in the active transaction
            // and PostgresUnitOfWork savepoint.
            dbContext.Database.AutoTransactionBehavior = AutoTransactionBehavior.Never;
        }

        return new DbContextTransactionEnlistment(
            dbContext,
            enlisted,
            disabledAutoTransaction,
            previousAutoTransactionBehavior
        );
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        if (_disabledAutoTransaction)
        {
            _dbContext.Database.AutoTransactionBehavior = _previousAutoTransactionBehavior;
        }

        if (_enlisted)
        {
            await _dbContext
                .Database.UseTransactionAsync(null, CancellationToken.None)
                .ConfigureAwait(false);
        }
    }
}
