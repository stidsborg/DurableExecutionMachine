using DurableExecutionMachine.Hosting;

namespace DurableExecutionMachine.Samples;

/// <summary>
/// Stands in for the host's database: persists the latest snapshot the host syncs to a file.
/// </summary>
public class FileStore(string filePath)
{
    public byte[]? Bytes => File.Exists(filePath) ? File.ReadAllBytes(filePath) : null;

    public Task Save(byte[] bytes, Resume resume) => File.WriteAllBytesAsync(filePath, bytes);
}
