package httpapi

import (
	"net/http"
	"strings"
	"unicode/utf8"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/api"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/routing"
)

const (
	maxNameLength  = 200
	maxLabelLength = 100
	maxRules       = 50
	maxBasisPoints = 10_000
)

func checkText(field, value string, maxLength int) error {
	if n := utf8.RuneCountInString(value); n < 1 || n > maxLength || strings.ContainsRune(value, 0) {
		return invalidf("%s must have 1 to %d characters", field, maxLength)
	}
	return nil
}

func (s *Server) CreateMerchant(w http.ResponseWriter, r *http.Request) {
	var body api.CreateMerchant
	if err := decode(r, &body, false); err != nil {
		s.fail(w, r, err)
		return
	}
	currencies, err := validateMerchant(body)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	m, err := s.Merchants.Create(r.Context(), uuid.NewV7(), body.Name, currencies)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusCreated, merchantResponse(m))
}

func validateMerchant(body api.CreateMerchant) ([]merchant.Currency, error) {
	if err := checkText("name", body.Name, maxNameLength); err != nil {
		return nil, err
	}
	if len(body.Currencies) == 0 {
		return nil, invalidf("currencies must not be empty")
	}
	seen := make(map[money.Currency]bool)
	currencies := make([]merchant.Currency, 0, len(body.Currencies))
	for _, c := range body.Currencies {
		currency, err := money.ParseCurrency(string(c.Currency))
		if err != nil {
			return nil, invalidf("%s", err)
		}
		if seen[currency] {
			return nil, invalidf("currency %s is listed twice", currency)
		}
		seen[currency] = true
		if c.FeeBps < 0 || c.FeeBps > maxBasisPoints {
			return nil, invalidf("fee_bps must be between 0 and %d", maxBasisPoints)
		}
		if c.FeeFixed < 0 || c.FeeFixed > money.MaxAmount || c.NegativeBalanceLimit < 0 || c.NegativeBalanceLimit > money.MaxAmount {
			return nil, invalidf("fee_fixed and negative_balance_limit must be between 0 and %d", money.MaxAmount)
		}
		currencies = append(currencies, merchant.Currency{
			Currency: currency, Fees: money.FeeSchedule{BasisPoints: c.FeeBps, Fixed: c.FeeFixed},
			NegativeBalanceLimit: c.NegativeBalanceLimit,
		})
	}
	return currencies, nil
}

func merchantResponse(m merchant.Merchant) api.Merchant {
	out := api.Merchant{
		Id: m.ID, Name: m.Name, Status: api.MerchantStatus(m.Status), CreatedAt: m.CreatedAt.UTC(),
		Currencies: make([]api.MerchantCurrency, 0, len(m.Currencies)),
	}
	for _, c := range m.Currencies {
		out.Currencies = append(out.Currencies, api.MerchantCurrency{
			Currency: api.Currency(c.Currency), FeeBps: c.Fees.BasisPoints, FeeFixed: c.Fees.Fixed,
			NegativeBalanceLimit: c.NegativeBalanceLimit,
		})
	}
	return out
}

func (s *Server) ListMerchants(w http.ResponseWriter, r *http.Request) {
	merchants, err := s.Merchants.List(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := api.MerchantList{Data: make([]api.Merchant, 0, len(merchants))}
	for _, m := range merchants {
		out.Data = append(out.Data, merchantResponse(m))
	}
	s.write(w, r, http.StatusOK, out)
}

func (s *Server) CreateApiKey(w http.ResponseWriter, r *http.Request, id api.ID) { //nolint:revive // The generated interface sets this name.
	var body api.CreateApiKey
	err := decode(r, &body, false)
	if err == nil {
		err = checkText("label", body.Label, maxLabelLength)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	key, err := s.Merchants.CreateKey(r.Context(), &id, body.Label)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusCreated, api.ApiKey{Id: key.ID, Secret: key.Secret, Label: key.Label, CreatedAt: key.CreatedAt.UTC()})
}

func (s *Server) RevokeApiKey(w http.ResponseWriter, r *http.Request, id api.ID) { //nolint:revive // The generated interface sets this name.
	if err := s.Merchants.RevokeKey(r.Context(), id); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) GetRoutingRules(w http.ResponseWriter, r *http.Request, id api.ID) {
	rules, err := s.Router.Rules(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := api.RoutingRules{Rules: make([]api.RoutingRule, 0, len(rules))}
	for _, rule := range rules {
		item := api.RoutingRule{MinAmount: rule.MinAmount, MaxAmount: rule.MaxAmount, Providers: rule.Providers}
		if rule.Currency != nil {
			item.Currency = new(api.Currency(*rule.Currency))
		}
		out.Rules = append(out.Rules, item)
	}
	s.write(w, r, http.StatusOK, out)
}

func (s *Server) ReplaceRoutingRules(w http.ResponseWriter, r *http.Request, id api.ID) {
	var body api.RoutingRules
	if err := decode(r, &body, false); err != nil {
		s.fail(w, r, err)
		return
	}
	if len(body.Rules) > maxRules {
		s.fail(w, r, invalidf("a merchant may have %d rules at most", maxRules))
		return
	}
	rules := make([]routing.Rule, 0, len(body.Rules))
	for _, item := range body.Rules {
		rule := routing.Rule{MinAmount: item.MinAmount, MaxAmount: item.MaxAmount, Providers: item.Providers}
		if item.Currency != nil {
			currency, err := money.ParseCurrency(string(*item.Currency))
			if err != nil {
				s.fail(w, r, invalidf("%s", err))
				return
			}
			rule.Currency = new(string(currency))
		}
		for _, amount := range []*int64{item.MinAmount, item.MaxAmount} {
			if err := checkAmount(amount); err != nil {
				s.fail(w, r, err)
				return
			}
		}
		rules = append(rules, rule)
	}
	if err := s.Router.Replace(r.Context(), id, rules); err != nil {
		s.fail(w, r, err)
		return
	}
	s.GetRoutingRules(w, r, id)
}

type imbalance struct {
	Currency   string `json:"currency"`
	Difference int64  `json:"difference"`
}

type drift struct {
	Account  string `json:"account"`
	Owner    string `json:"owner"`
	Currency string `json:"currency"`
	Stored   int64  `json:"stored"`
	Computed int64  `json:"computed"`
}

func (s *Server) CheckLedgerIntegrity(w http.ResponseWriter, r *http.Request) {
	report, err := ledger.CheckIntegrity(r.Context(), s.Pool)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := struct {
		OK         bool        `json:"ok"`
		Imbalances []imbalance `json:"imbalances"`
		Drift      []drift     `json:"drift"`
	}{OK: report.OK()}
	for _, i := range report.Imbalances {
		out.Imbalances = append(out.Imbalances, imbalance(i))
	}
	for _, d := range report.Drift {
		out.Drift = append(out.Drift, drift{Account: d.Kind, Owner: d.Owner, Currency: d.Currency, Stored: d.Stored, Computed: d.Computed})
	}
	s.write(w, r, http.StatusOK, out)
}
