export const normalizeBinanceTrade = (data: any): any => {
    return {
        symbol: data.s,
        price: parseFloat(data.p),
        quantity: parseFloat(data.q),
        timestamp: data.E, // Event time
    };
};