IF OBJECT_ID(N'[asyncomnia].[Saga]', N'U') IS NULL
BEGIN
    CREATE TABLE [asyncomnia].[Saga]
    (
        [SagaId] bigint IDENTITY(1,1) NOT NULL,
        [SagaName] varchar(128) NOT NULL,
        [CorrelationId] uniqueidentifier NOT NULL,
        [CurrentState] nvarchar(255) NOT NULL,

        [DataJson] nvarchar(max) NOT NULL,
        [DataVersion] int NOT NULL CONSTRAINT [DF_Saga_DataVersion] DEFAULT (1),

        [CreatedAt] datetimeoffset(7) NOT NULL CONSTRAINT [DF_Saga_CreatedAt] DEFAULT (SYSUTCDATETIME()),
        [UpdatedAt] datetimeoffset(7) NOT NULL CONSTRAINT [DF_Saga_UpdatedAt] DEFAULT (SYSUTCDATETIME()),

        CONSTRAINT [PK_Saga] PRIMARY KEY CLUSTERED
        (
            [SagaId]
        ),

        CONSTRAINT [CK_Saga_SagaName] CHECK (LEN(LTRIM(RTRIM([SagaName]))) > 0),
        CONSTRAINT [CK_Saga_CurrentState] CHECK (LEN(LTRIM(RTRIM([CurrentState]))) > 0),
        CONSTRAINT [CK_Saga_DataVersion] CHECK ([DataVersion] >= 1),
        CONSTRAINT [CK_Saga_DataJson] CHECK (ISJSON([DataJson]) = 1)
    );

    CREATE UNIQUE NONCLUSTERED INDEX [UX_Saga_SagaName_CorrelationId]
        ON [asyncomnia].[Saga]
        (
            [SagaName],
            [CorrelationId]
        );
END;
