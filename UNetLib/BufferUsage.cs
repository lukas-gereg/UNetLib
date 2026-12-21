namespace UNetLib;

// Counts retained payloads for one peer. Reserve both limits together so a
// failed reservation never consumes part of the budget.
internal struct BufferUsage
{
    private int _count;
    private int _bytes;

    public bool TryReserve(int length, int maxCount, int maxBytes)
    {
        if (_count >= maxCount || _bytes + (long)length > maxBytes)
        {
            return false;
        }

        _count++;
        _bytes += length;

        return true;
    }

    public void Release(int length)
    {
        _count--;
        _bytes -= length;
    }
}
