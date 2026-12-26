using DurableExecutionMachine.Flows;

namespace DurableExecutionMachine.Tests;

// lets a test write its flow as a lambda
internal sealed class LambdaFlow<TParam, TResult>(Func<TParam, Context, Task<TResult>> run) : IFlow<TParam, TResult>
{
    public Task<TResult> Run(TParam param, Context ctx) => run(param, ctx);
}
