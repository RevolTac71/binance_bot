# Binance Bot

바이낸스 시장 데이터를 활용해 거래 전략과 위험관리, 주문 처리 구조를 연구한 Python 프로젝트입니다. 거래 판단과 실행을 별도 모듈로 관리하며, 저장된 거래 이력을 대시보드에서 살펴볼 수 있도록 구성했습니다.

## 구성

```mermaid
flowchart LR
    A[시장 데이터] --> B[전략 모듈]
    B --> C[위험관리]
    C --> D[주문 실행]
    D --> E[거래 로그]
    E --> F[대시보드]
```

| 파일 | 역할 |
| --- | --- |
| [data_pipeline.py](data_pipeline.py), [hft_pipeline.py](hft_pipeline.py) | 시장 데이터 수집 |
| [strategy.py](strategy.py) | 전략 판단 |
| [risk_management.py](risk_management.py) | 위험관리 |
| [execution.py](execution.py) | 주문 처리 |
| [database.py](database.py) | 거래 기록 저장 |
| [dashboard/](dashboard/) | 거래 이력과 요약 통계 대시보드 |
| [notification.py](notification.py), [telegram_commands.py](telegram_commands.py) | 텔레그램 알림 및 명령 |

## 기술 구성

Python, asyncio, CCXT, WebSocket, pandas, SQLAlchemy, PostgreSQL/Supabase, React, Vite

## 문서

- [시스템 설계](docs/blueprints/architecture_blueprint.md)
- [볼린저 밴드 스퀴즈 돌파 전략](docs/strategies/bb_squeeze_breakout.md)
- [대시보드](dashboard/README.md)

실거래 주문을 보낼 수 있는 코드가 포함되어 있습니다. 별도 안전 검증 없이 실행하지 마세요. 거래 성과는 검증되지 않았으며, 투자 권유 목적의 프로젝트가 아닙니다.
