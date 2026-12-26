namespace DurableExecutionMachine.Flows;

public interface IFlow<TParam, TResult>
{
    Task<TResult> Run(TParam param, Context ctx);
}
