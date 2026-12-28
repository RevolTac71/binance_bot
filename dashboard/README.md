# Trading Dashboard

Supabase의 `trade_logs` 테이블에 저장된 거래 이력을 조회하는 React 화면입니다. 최근 50건을 기준으로 승률, 손익, 거래 상태 및 거래 목록을 표시합니다.

## 실행

```bash
npm install
npm run dev
```

[.env.example](.env.example)의 항목에 맞춰 별도 테스트용 Supabase 프로젝트를 설정하세요. DB 접근 권한과 RLS 정책을 확인한 뒤 사용해야 합니다.

```bash
npm run build
npm run lint
```

화면은 주문을 제출하는 기능이 아니라 거래 로그 조회에 사용됩니다. 표시되는 통계는 전체 계좌의 실적을 의미하지 않습니다.

[상위 프로젝트](../README.md)
